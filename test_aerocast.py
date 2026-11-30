#!/usr/bin/env python3
"""
Exhaustive behavioral verification suite for AeroCast-TH (`aerocast_web`).

Covers:
1. Module imports, WSGI entrypoint exports (`app`, `application`, `wsgi_app`), HTTP/1.1 protocol,
   and zero import-time network blocking.
2. Full HTTP (`AeroCastHandler` / `ThreadingAeroCastServer`) & WSGI (`wsgi_app`) parity:
   /, /verification, /app.css, /shared.js, /manifest.json, /logo.png, /favicon.png,
   /api/snapshot (lean vs ?full=1 vs ?force=1), /api/airports, /api/taf/VTSP, /api/taf?icao=VTBD,
   /api/metar_history?icao=ALL, /api/metar_history?icao=VTBD&hours=24 (int visibility_m & matched_taf),
   /api/cadence, /api/archive, /api/archive?icao=VTSP, /api/verification_history,
   /api/export_csv, /api/archive_csv, POST /api/sync, OPTIONS, ETag -> 304 Not Modified,
   gzip Content-Encoding, HTTP/1.1 keep-alive socket reuse, and 404 blocking sensitive/unknown paths.
3. Edge cases & domain accuracy: Read-only FS fallbacks, Open-Meteo batch sounding + offline fallback,
   concurrent HTTP & WSGI requests, Nov 30 -> Dec 01 / Dec 31 -> Jan 01 / Feb 28 -> Mar 01 TAF rollovers,
   standalone TS/VCTS/VCSH, TREND-stripped METAR parsing, AIP VTBD/VTBS runways, CALM/VRB/gust/sector
   runway vectors, OFFICIAL_TAF_VS_METAR skill (None on zero denominator), cadence, and CSV dedup.
4. Optional live NOAA + Open-Meteo verification when `AEROCAST_LIVE=1`.
"""

from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timedelta, timezone
import gzip
import http.client
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock
import urllib.error
import urllib.parse
import urllib.request

AEROCAST_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(AEROCAST_DIR)
if AEROCAST_DIR not in sys.path:
    sys.path.insert(0, AEROCAST_DIR)

import app as app_mod
import database
import metar_history
import server
import taf as taf_mod
import taf_decoder


class _FakeHTTPResponse:
    def __init__(self, text: str, status: int = 200):
        self._data = text.encode("utf-8")
        self.status = status

    def read(self) -> bytes:
        return self._data

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def _format_zulu_stamp(dt: datetime) -> str:
    return dt.strftime("%d%H%M") + "Z"


def _build_synthetic_upstream_responder(now_utc: datetime, dry_all: bool = False):
    """
    Produces realistic multi-hour NOAA AWC + Open-Meteo responses for all 26 Thai airports.
    Orders VTBD oldest-first with COR + trailing NIL to verify newest non-NIL selection.
    """
    t_old = now_utc - timedelta(hours=2)
    t_mid = now_utc - timedelta(hours=1)
    t_new = now_utc
    z_old = _format_zulu_stamp(t_old)
    z_mid = _format_zulu_stamp(t_mid)
    z_new = _format_zulu_stamp(t_new)

    v_start = now_utc.strftime("%d%H")
    v_end = (now_utc + timedelta(hours=24)).strftime("%d%H")
    t_issue = (now_utc - timedelta(hours=1)).strftime("%d%H00Z")
    t_issue_old = (now_utc - timedelta(hours=7)).strftime("%d%H00Z")

    icaos = [a["icao"] for a in database.AIRPORTS_CONFIG]
    metar_lines = []
    taf_lines = []

    for icao in icaos:
        if icao == "VTBD" and not dry_all:
            metar_lines.append(f"METAR VTBD {z_old} 12005KT 9999 FEW025 28/22 Q1014 NOSIG")
            metar_lines.append(f"METAR VTBD {z_mid} 08008KT 9999 SCT030 29/22 Q1014 NOSIG")
            metar_lines.append(f"METAR COR VTBD {z_new} 02912G22KT 360V070 4000 -TSRA FEW018CB BKN030 27/24 Q1012 NOSIG")
            metar_lines.append(f"METAR VTBD {z_new} NIL")
            taf_lines.append(f"TAF VTBD {t_issue_old} {v_start}/{v_end} 06008KT 9999 FEW025")
            taf_lines.append(
                f"TAF AMD VTBD {t_issue} {v_start}/{v_end} 04010KT 9999 SCT025 "
                f"TEMPO {v_start}/{v_end} 3500 TSRA FEW018CB"
            )
        elif icao == "VTSP" and not dry_all:
            metar_lines.append(f"METAR VTSP {z_old} 26008KT 9999 FEW020 29/25 Q1010 NOSIG")
            metar_lines.append(f"METAR VTSP {z_new} 09010KT 6000 -RA FEW018CB SCT022 27/25 Q1010 NOSIG")
            taf_lines.append(
                f"TAF VTSP {t_issue} {v_start}/{v_end} 08008KT 9999 SCT020 "
                f"TEMPO {v_start}/{v_end} 4000 SHRA FEW018CB"
            )
        elif icao == "VTSE":
            metar_lines.append(f"METAR VTSE {z_new} VRB05KT 9000 FEW020 28/24 Q1012 NOSIG")
            taf_lines.append(f"TAF VTSE {t_issue} {v_start}/{v_end} 05008KT 9999 SCT020")
        elif icao == "VTCC":
            metar_lines.append(f"METAR VTCC {z_new} 12005KT 9999 FEW030 29/18 Q1015 NOSIG")
            taf_lines.append(f"TAF VTCC {t_issue} {v_start}/{v_end} 12006KT 9999 FEW030")
        else:
            metar_lines.append(f"METAR {icao} {z_new} 07006KT 9999 FEW025 29/23 Q1013 NOSIG")
            taf_lines.append(f"TAF {icao} {t_issue} {v_start}/{v_end} 07008KT 9999 FEW025")

    hour_str = now_utc.strftime("%Y-%m-%dT%H:00")
    open_meteo_payload = [
        {
            "latitude": apt["lat"],
            "longitude": apt["lon"],
            "current": {"time": hour_str, "precipitation": 0.4 if apt["icao"] in ("VTBD", "VTSP") else 0.0},
            "hourly": {
                "time": [hour_str],
                "cape": [1450.0 if apt["icao"] in ("VTBD", "VTSP") else 320.0],
                "convective_inhibition": [12.0],
                "total_column_integrated_water_vapour": [52.4],
                "precipitation_probability": [70 if apt["icao"] in ("VTBD", "VTSP") else 10],
                "precipitation": [0.4 if apt["icao"] in ("VTBD", "VTSP") else 0.0],
            },
        }
        for apt in database.AIRPORTS_CONFIG
    ]

    def fake_urlopen(req, *args, **kwargs):
        url = req.full_url if hasattr(req, "full_url") else str(req)
        parsed = urllib.parse.urlparse(url)
        qs = urllib.parse.parse_qs(parsed.query)

        if "api.open-meteo.com" in parsed.netloc:
            return _FakeHTTPResponse(json.dumps(open_meteo_payload))

        req_ids = [x.strip().upper() for x in qs.get("ids", [""])[0].split(",") if x.strip()]

        if "/api/data/taf" in parsed.path:
            if not req_ids:
                return _FakeHTTPResponse("\n".join(taf_lines))
            selected = [
                line for line in taf_lines
                if any(f" {rid} " in f" {line} " for rid in req_ids)
            ]
            return _FakeHTTPResponse("\n".join(selected))

        if "/api/data/metar" in parsed.path:
            selected = [
                line for line in metar_lines
                if any(f" {rid} " in f" {line} " for rid in req_ids)
            ]
            if qs.get("taf", ["0"])[0] == "1":
                selected.extend(
                    line for line in taf_lines
                    if any(f" {rid} " in f" {line} " for rid in req_ids)
                )
            return _FakeHTTPResponse("\n".join(selected))

        raise urllib.error.URLError(f"Unexpected test URL: {url}")

    return fake_urlopen


class _IsolatedPersistenceMixin:
    """Redirects DB_FILE, ARCHIVE_CSV_FILE, and _FALLBACK_DIR to an isolated temp directory."""

    def setUp(self):
        super().setUp()
        self._tmpdir = tempfile.TemporaryDirectory()
        self._orig_db_file = database.DB_FILE
        self._orig_csv_file = database.ARCHIVE_CSV_FILE
        self._orig_fallback_dir = database._FALLBACK_DIR
        self._orig_last_slot = server.last_ingested_slot

        database.DB_FILE = os.path.join(self._tmpdir.name, "aerocast_db.json")
        database.ARCHIVE_CSV_FILE = os.path.join(self._tmpdir.name, "observations_archive.csv")
        database._FALLBACK_DIR = os.path.join(self._tmpdir.name, "fallback")
        database._IN_MEMORY_FALLBACK.clear()
        database._DB_CACHE.clear()
        with server.cache_lock:
            server.taf_cache.clear()
            server.metar_cache.clear()
            server.sounding_cache.clear()
        server.last_ingested_slot = None

    def tearDown(self):
        database.DB_FILE = self._orig_db_file
        database.ARCHIVE_CSV_FILE = self._orig_csv_file
        database._FALLBACK_DIR = self._orig_fallback_dir
        database._IN_MEMORY_FALLBACK.clear()
        database._DB_CACHE.clear()
        with server.cache_lock:
            server.taf_cache.clear()
            server.metar_cache.clear()
            server.sounding_cache.clear()
        server.last_ingested_slot = self._orig_last_slot
        self._tmpdir.cleanup()
        super().tearDown()


def _invoke_wsgi(method: str, path_with_query: str, extra_headers: dict | None = None):
    """Calls app_mod.wsgi_app via PEP 3333 environ and returns (status_code, headers_dict, body_bytes)."""
    parsed = urllib.parse.urlsplit(path_with_query)
    environ = {
        "REQUEST_METHOD": method.upper(),
        "PATH_INFO": parsed.path or "/",
        "QUERY_STRING": parsed.query or "",
        "SERVER_NAME": "localhost",
        "SERVER_PORT": "8080",
        "wsgi.url_scheme": "http",
        "wsgi.input": io.BytesIO(b""),
    }
    if extra_headers:
        for k, v in extra_headers.items():
            environ["HTTP_" + k.upper().replace("-", "_")] = v

    captured = {}

    def start_response(status, headers, exc_info=None):
        captured["status"] = status
        captured["headers"] = {k.lower(): v for k, v in headers}

    body_chunks = app_mod.app(environ, start_response)
    raw_body = b"".join(body_chunks)
    if captured["headers"].get("content-encoding") == "gzip" and raw_body:
        raw_body = gzip.decompress(raw_body)
    code = int(captured["status"].split(" ", 1)[0])
    return code, captured["headers"], raw_body


class TestAppAndModuleImports(unittest.TestCase):
    def test_package_import_non_blocking_and_exports(self):
        probe = (
            "import time, urllib.request; "
            "calls = []; "
            "urllib.request.urlopen = lambda *a, **k: calls.append(a); "
            "t0 = time.perf_counter(); "
            "import aerocast_web.app as a, aerocast_web.server as s; "
            "dt = time.perf_counter() - t0; "
            "assert len(calls) == 0, f'Unexpected import network calls: {calls}'; "
            "assert callable(a.app) and callable(a.application) and callable(a.wsgi_app); "
            "assert not hasattr(a, 'handler'), 'app must not export handler'; "
            "assert not hasattr(s, 'handler'), 'server must not export handler'; "
            "assert s.AeroCastHandler.protocol_version == 'HTTP/1.1'; "
            "assert callable(s.run_server); "
            "print(f'OK:{dt:.4f}')"
        )
        proc = subprocess.run(
            [sys.executable, "-c", probe],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("OK:", proc.stdout)


class TestWsgiAndHttpRoutes(_IsolatedPersistenceMixin, unittest.TestCase):
    def _assert_all_route_contracts(self, request_fn, label: str):
        # 1. HTML & Shared Static Assets (/ , /verification, /app.css, /shared.js, /manifest.json, /logo.png, /favicon.png)
        code, hdrs, body = request_fn("GET", "/", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200, f"{label} GET /")
        self.assertIn("text/html", hdrs.get("content-type", ""))
        self.assertEqual(hdrs.get("cache-control"), "no-cache")
        self.assertEqual(hdrs.get("content-encoding"), "gzip")
        self.assertIn("etag", hdrs)
        html_index = body.decode("utf-8", errors="replace")
        self.assertIn("AeroCast-TH", html_index)
        self.assertIn("app.css", html_index)
        self.assertIn("shared.js", html_index)

        code_304, _, body_304 = request_fn("GET", "/", {"If-None-Match": hdrs["etag"]})
        self.assertEqual(code_304, 304)
        self.assertEqual(body_304, b"")

        code, hdrs, body = request_fn("GET", "/verification", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200, f"{label} GET /verification")
        self.assertEqual(hdrs.get("cache-control"), "no-cache")
        self.assertEqual(hdrs.get("content-encoding"), "gzip")
        self.assertIn("Verification", body.decode("utf-8", errors="replace"))

        for static_path, expected_ct in [
            ("/app.css", "text/css"),
            ("/shared.js", "application/javascript"),
            ("/manifest.json", "application/json"),
            ("/logo.png", "image/png"),
            ("/favicon.png", "image/png"),
        ]:
            code, hdrs, body = request_fn("GET", static_path, {"Accept-Encoding": "gzip"})
            self.assertEqual(code, 200, f"{label} {static_path}")
            self.assertIn(expected_ct, hdrs.get("content-type", ""))
            self.assertEqual(hdrs.get("cache-control"), "public, max-age=86400")
            self.assertIn("etag", hdrs)
            self.assertGreater(len(body), 0)
            if static_path in ("/app.css", "/shared.js", "/manifest.json"):
                self.assertEqual(hdrs.get("content-encoding"), "gzip")
            code_s304, _, _ = request_fn("GET", static_path, {"If-None-Match": hdrs["etag"]})
            self.assertEqual(code_s304, 304)

        # 2. GET /api/airports (cached 86400 + ETag + gzip)
        code, hdrs, body = request_fn("GET", "/api/airports", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200)
        self.assertIn("application/json", hdrs.get("content-type", ""))
        self.assertEqual(hdrs.get("cache-control"), "public, max-age=86400")
        self.assertEqual(hdrs.get("content-encoding"), "gzip")
        self.assertIn("etag", hdrs)
        airports_list = json.loads(body)
        self.assertEqual(len(airports_list), 26)
        self.assertEqual(airports_list[0]["icao"], "VTBD")
        code_a304, _, _ = request_fn("GET", "/api/airports", {"If-None-Match": hdrs["etag"]})
        self.assertEqual(code_a304, 304)

        # 3. GET /api/cadence
        code, hdrs, body = request_fn("GET", "/api/cadence")
        self.assertEqual(code, 200)
        self.assertIn("no-store", hdrs.get("cache-control", ""))
        cadence = json.loads(body)
        self.assertEqual(cadence["slots_minute"], [10, 40])
        self.assertIn("next_slot_zulu", cadence)

        # 4. GET /api/snapshot (lean default, ETag -> 304, ?force=1 bypasses 304, ?full=1 includes histories)
        code, hdrs, body = request_fn("GET", "/api/snapshot", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("cache-control"), "no-cache")
        self.assertEqual(hdrs.get("content-encoding"), "gzip")
        self.assertIn("etag", hdrs)
        snap = json.loads(body)
        self.assertTrue(snap["is_live"])
        self.assertTrue(snap["sounding_live"])
        self.assertEqual(len(snap["airports"]), 26)
        self.assertNotIn("metar_taf_archive", snap)
        self.assertNotIn("verification_history", snap)
        self.assertNotIn("metar_history", snap["airports"]["VTBD"])
        self.assertNotIn("taf_history", snap["airports"]["VTBD"])
        self.assertIn("COR", snap["airports"]["VTBD"]["latest_metar"]["raw_text"])
        self.assertNotIn("NIL", snap["airports"]["VTBD"]["latest_metar"]["raw_text"])
        self.assertIn("TAF AMD VTBD", snap["airports"]["VTBD"]["active_taf"]["raw_text"])
        self.assertEqual(snap["airports"]["VTBD"]["model_sounding"]["cape"], 1450.0)
        self.assertEqual(snap["airports"]["VTBD"]["model_sounding"]["source"], "Open-Meteo NWP")
        self.assertEqual(snap["airports"]["VTSE"]["latest_metar"]["wind_dir"], "VRB")
        self.assertEqual(snap["airports"]["VTCC"]["latest_metar"]["wind_speed_kt"], 5)
        self.assertEqual(snap["current_verification"]["methodology"], "OFFICIAL_TAF_VS_METAR")
        self.assertIn("pod_percent", snap["current_verification"])

        code_snap_304, _, _ = request_fn("GET", "/api/snapshot", {"If-None-Match": hdrs["etag"]})
        self.assertEqual(code_snap_304, 304)

        code_f, _, body_f = request_fn("GET", "/api/snapshot?force=1", {"If-None-Match": hdrs["etag"], "Accept-Encoding": "gzip"})
        self.assertEqual(code_f, 200)
        self.assertTrue(json.loads(body_f)["is_live"])

        code_full, _, body_full = request_fn("GET", "/api/snapshot?full=1", {"Accept-Encoding": "gzip"})
        self.assertEqual(code_full, 200)
        snap_full = json.loads(body_full)
        self.assertIn("metar_taf_archive", snap_full)
        self.assertIn("verification_history", snap_full)
        self.assertIn("metar_history", snap_full["airports"]["VTBD"])
        self.assertIn("taf_history", snap_full["airports"]["VTBD"])

        # 5. GET /api/taf/VTSP & /api/taf?icao=VTBD
        code, hdrs, body = request_fn("GET", "/api/taf/VTSP")
        self.assertEqual(code, 200)
        self.assertIn("no-store", hdrs.get("cache-control", ""))
        taf_vtsp = json.loads(body)
        self.assertEqual(taf_vtsp["icao"], "VTSP")
        self.assertTrue(taf_vtsp["is_live"])
        self.assertIsNotNone(taf_vtsp["decoded"])

        code, _, body = request_fn("GET", "/api/taf?icao=VTBD")
        self.assertEqual(code, 200)
        taf_vtbd = json.loads(body)
        self.assertEqual(taf_vtbd["icao"], "VTBD")
        self.assertTrue(taf_vtbd["is_live"])

        # 6. GET /api/metar_history?icao=ALL & ?icao=VTBD&hours=24 (int visibility_m & matched_taf)
        code, hdrs, body = request_fn("GET", "/api/metar_history?icao=ALL", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200)
        self.assertIn("no-store", hdrs.get("cache-control", ""))
        fleet_m = json.loads(body)
        self.assertTrue(fleet_m["is_live"])
        self.assertEqual(fleet_m["count"], 26)
        self.assertIn("COR", fleet_m["metars"]["VTBD"])

        code, _, body = request_fn("GET", "/api/metar_history?icao=VTBD&hours=24", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200)
        hist_vtbd = json.loads(body)
        self.assertEqual(hist_vtbd["icao"], "VTBD")
        self.assertTrue(hist_vtbd["is_live"])
        self.assertGreaterEqual(hist_vtbd["count"], 3)
        first_obs = hist_vtbd["observations"][0]
        self.assertIn("COR", first_obs["raw_text"])
        self.assertIsInstance(first_obs["visibility_m"], int)
        self.assertIsNotNone(first_obs["matched_taf"])
        self.assertIn(first_obs["matched_taf"]["verdict"], ("FORECAST_HIT", "TAF_DEFICIT", "TAF_FALSE_ALARM", "MATCHED", "UNFORECAST_LOW_VIS"))
        self.assertIn("verification_summary", hist_vtbd)

        # 7. GET /api/archive & /api/archive?icao=VTSP & alias VTSK -> VTSF
        code, hdrs, body = request_fn("GET", "/api/archive", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200)
        self.assertIn("no-store", hdrs.get("cache-control", ""))
        self.assertGreaterEqual(json.loads(body)["count"], 1)

        code, _, body = request_fn("GET", "/api/archive?icao=VTSP")
        self.assertEqual(code, 200)
        arch_vtsp = json.loads(body)
        self.assertEqual(arch_vtsp["icao"], "VTSP")
        self.assertGreaterEqual(arch_vtsp["metar_history_count"], 1)

        code, _, body = request_fn("GET", "/api/archive?icao=VTSK")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["icao"], "VTSF")

        # 8. GET /api/verification_history
        code, hdrs, body = request_fn("GET", "/api/verification_history")
        self.assertEqual(code, 200)
        self.assertIn("no-store", hdrs.get("cache-control", ""))
        vh = json.loads(body)
        self.assertGreaterEqual(vh["count"], 1)
        self.assertEqual(vh["current"]["methodology"], "OFFICIAL_TAF_VS_METAR")

        # 9. GET /api/export_csv & /api/archive_csv
        code, hdrs, body = request_fn("GET", "/api/export_csv", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200)
        self.assertIn("text/csv", hdrs.get("content-type", ""))
        self.assertIn("aerocast_fleet_status.csv", hdrs.get("content-disposition", ""))
        self.assertEqual(len(list(csv.reader(io.StringIO(body.decode("utf-8"))))), 27)

        code, hdrs, body = request_fn("GET", "/api/archive_csv", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200)
        self.assertIn("text/csv", hdrs.get("content-type", ""))
        self.assertIn("aerocast_observations_archive.csv", hdrs.get("content-disposition", ""))
        arch_csv_rows = list(csv.reader(io.StringIO(body.decode("utf-8"))))
        self.assertGreaterEqual(len(arch_csv_rows), 27)
        self.assertEqual(arch_csv_rows[0][0], "fetch_timestamp_utc")

        # 10. POST /api/sync
        code, hdrs, body = request_fn("POST", "/api/sync", {"Accept-Encoding": "gzip"})
        self.assertEqual(code, 200, f"{label} POST /api/sync")
        self.assertIn("application/json", hdrs.get("content-type", ""))
        self.assertIn("no-store", hdrs.get("cache-control", ""))
        sync_snap = json.loads(body)
        self.assertTrue(sync_snap["is_live"])
        self.assertNotIn("metar_taf_archive", sync_snap)

        # 11. OPTIONS & Clean 404 blocking sensitive/unknown paths
        code, hdrs, _ = request_fn("OPTIONS", "/api/snapshot")
        self.assertEqual(code, 204)
        self.assertEqual(hdrs.get("access-control-allow-origin"), "*")
        self.assertIn("POST", hdrs.get("access-control-allow-methods", ""))

        for blocked_path in ("/api/unknown_endpoint_xyz", "/unknown_page.html", "/server.py", "/aerocast_db.json", "/observations_archive.csv"):
            code, _, _ = request_fn("GET", blocked_path)
            self.assertEqual(code, 404, f"{label} expected 404 for {blocked_path}")

    def test_wsgi_all_routes(self):
        now_utc = datetime.now(timezone.utc)
        responder = _build_synthetic_upstream_responder(now_utc)
        with mock.patch("urllib.request.urlopen", side_effect=responder):
            self._assert_all_route_contracts(_invoke_wsgi, "WSGI")

    def test_http_server_all_routes_keepalive_and_concurrency(self):
        now_utc = datetime.now(timezone.utc)
        responder = _build_synthetic_upstream_responder(now_utc)

        try:
            httpd = server.ThreadingAeroCastServer(("127.0.0.1", 0), server.AeroCastHandler)
        except PermissionError as exc:
            self.skipTest(f"Loopback TCP bind blocked by sandbox policy: {exc}")

        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()

        def http_request(method: str, path_with_query: str, extra_headers: dict | None = None):
            url = f"http://127.0.0.1:{port}{path_with_query}"
            hdrs_in = dict(extra_headers or {})
            req = urllib.request.Request(url, method=method, headers=hdrs_in, data=(b"" if method == "POST" else None))
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    hdrs = {k.lower(): v for k, v in resp.headers.items()}
                    raw = resp.read()
                    if hdrs.get("content-encoding") == "gzip" and raw:
                        raw = gzip.decompress(raw)
                    return resp.status, hdrs, raw
            except urllib.error.HTTPError as err:
                hdrs = {k.lower(): v for k, v in err.headers.items()}
                return err.code, hdrs, err.read()

        real_urlopen = urllib.request.urlopen

        def selective_urlopen(req, *args, **kwargs):
            url = req.full_url if hasattr(req, "full_url") else str(req)
            if url.startswith(f"http://127.0.0.1:{port}"):
                return real_urlopen(req, *args, **kwargs)
            return responder(req, *args, **kwargs)

        try:
            with mock.patch("urllib.request.urlopen", side_effect=selective_urlopen):
                self._assert_all_route_contracts(http_request, "HTTP")

                # Verify HTTP/1.1 persistent keep-alive connection reuse across sequential requests
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
                try:
                    conn.request("GET", "/", headers={"Accept-Encoding": "gzip"})
                    r1 = conn.getresponse()
                    r1.read()
                    sock_id = id(conn.sock)
                    self.assertEqual(r1.status, 200)
                    for path in ("/app.css", "/shared.js", "/api/snapshot", "/api/cadence"):
                        conn.request("GET", path, headers={"Accept-Encoding": "gzip"})
                        rn = conn.getresponse()
                        rn.read()
                        self.assertIn(rn.status, (200, 304))
                        self.assertEqual(id(conn.sock), sock_id, f"Socket was not reused on {path}")
                finally:
                    conn.close()

                # Concurrent multi-client HTTP requests
                concurrent_paths = [
                    ("GET", "/api/snapshot"),
                    ("GET", "/api/cadence"),
                    ("GET", "/api/taf/VTSP"),
                    ("GET", "/api/metar_history?icao=VTBD&hours=24"),
                    ("GET", "/api/archive?icao=VTSP"),
                    ("GET", "/api/export_csv"),
                    ("POST", "/api/sync"),
                    ("GET", "/verification"),
                ]
                with ThreadPoolExecutor(max_workers=8) as pool:
                    results = list(pool.map(lambda item: http_request(*item), concurrent_paths * 2))
                for code, _, body in results:
                    self.assertEqual(code, 200)
                    self.assertGreater(len(body), 0)
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=2)


class TestTafDecoderEdgeCases(unittest.TestCase):
    def test_nov_30_to_dec_01_month_rollover(self):
        taf_str = (
            "TAF VTBD 301700Z 3018/0124 08008KT 9999 FEW025 "
            "FM010000 18015KT 3000 +TSRA FEW018CB"
        )
        decoded = taf_decoder.decode_taf(taf_str)

        before_fm = taf_decoder.get_forecast_for_time(
            decoded, datetime(2026, 11, 30, 18, 30, tzinfo=timezone.utc)
        )
        self.assertFalse(before_fm.has_forecast_rain)
        self.assertEqual(before_fm.forecast_min_vis_m, 9999)
        self.assertEqual(before_fm.forecast_wind_str, "080/8KT")

        after_fm = taf_decoder.get_forecast_for_time(
            decoded, datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc)
        )
        self.assertTrue(after_fm.has_forecast_rain)
        self.assertEqual(after_fm.forecast_min_vis_m, 3000)
        self.assertEqual(after_fm.forecast_wind_str, "180/15KT")

    def test_dec_31_to_jan_01_year_rollover(self):
        taf_str = (
            "TAF VTSP 311700Z 3118/0124 07008KT 9999 FEW020 "
            "TEMPO 3122/0102 4000 TSRA FEW018CB "
            "BECMG 0106/0108 18012KT"
        )
        decoded = taf_decoder.decode_taf(taf_str)

        at_23z = taf_decoder.get_forecast_for_time(
            decoded, datetime(2026, 12, 31, 23, 0, tzinfo=timezone.utc)
        )
        self.assertTrue(at_23z.has_forecast_rain)
        self.assertIn("TEMPO 3122/0102", at_23z.active_tempo_groups)
        self.assertEqual(at_23z.forecast_wind_str, "070/8KT")

        at_01z = taf_decoder.get_forecast_for_time(
            decoded, datetime(2027, 1, 1, 1, 0, tzinfo=timezone.utc)
        )
        self.assertTrue(at_01z.has_forecast_rain)
        self.assertIn("TEMPO 3122/0102", at_01z.active_tempo_groups)

        at_09z = taf_decoder.get_forecast_for_time(
            decoded, datetime(2027, 1, 1, 9, 0, tzinfo=timezone.utc)
        )
        self.assertFalse(at_09z.has_forecast_rain)
        self.assertEqual(at_09z.forecast_wind_str, "180/12KT")

    def test_feb_28_to_mar_01_non_leap_rollover(self):
        taf_str = "TAF VTSS 281700Z 2818/0124 09006KT 9999 FEW025 TEMPO 2822/0102 3000 -TSRA FEW018CB"
        decoded = taf_decoder.decode_taf(taf_str)
        res = taf_decoder.get_forecast_for_time(
            decoded, datetime(2026, 3, 1, 1, 0, tzinfo=timezone.utc)
        )
        self.assertTrue(res.has_forecast_rain)
        self.assertEqual(res.forecast_min_vis_m, 3000)

    def test_attached_tempo_token_amd_cor_standalone_ts_vcts_vcsh_and_trend_strip(self):
        taf_attached = "TAF AMD COR VTBD 201100Z 2012/2118 08008KT 9999 FEW025 TEMPO 2012/2016-TSRA FEW018CB="
        decoded = taf_decoder.decode_taf(taf_attached)
        self.assertEqual(decoded.icao, "VTBD")
        self.assertTrue(decoded.is_amended)
        self.assertTrue(decoded.is_corrected)
        self.assertEqual(decoded.issue_zulu, "1100Z")

        res = taf_decoder.get_forecast_for_time(
            decoded, datetime(2026, 11, 20, 14, 0, tzinfo=timezone.utc)
        )
        self.assertTrue(res.has_forecast_rain)
        self.assertTrue(res.has_forecast_ts)

        # Standalone TS, VCTS, and VCSH
        for tok, exp_ts, exp_rain in [("TS", True, False), ("VCTS", True, False), ("VCSH", False, False)]:
            w = taf_decoder.parse_weather_token(tok)
            self.assertIsNotNone(w, tok)
            self.assertEqual(w.is_ts, exp_ts, tok)
            self.assertEqual(w.is_rain, exp_rain, tok)

        d_vcts = taf_decoder.decode_taf("TAF VTBD 290500Z 2906/3012 06008KT 9999 VCTS FEW025CB")
        r_vcts = taf_decoder.get_forecast_for_time(d_vcts, datetime(2026, 11, 29, 8, 0, tzinfo=timezone.utc))
        self.assertTrue(r_vcts.has_forecast_ts)
        self.assertFalse(r_vcts.has_forecast_rain)

        # Dry METAR with BECMG TSRA TREND must NOT be scored as observed rain/TS
        taf_clear = "TAF VTBD 290500Z 2906/3012 03008KT 9999 FEW030"
        metar_trend = "METAR VTBD 290800Z 03008KT 9999 FEW030 29/19 Q1016 BECMG TL0840 3000 TSRA"
        v_trend = taf_decoder.verify_metar_against_taf(
            metar_trend, taf_clear, datetime(2026, 11, 29, 8, 0, tzinfo=timezone.utc)
        )
        self.assertFalse(v_trend["metar_has_rain"])
        self.assertFalse(v_trend["metar_has_ts"])
        self.assertFalse(v_trend["is_alert"])

        for empty_or_nil in ("", "   ", "TAF VTBD 290500Z NIL", "TAF CNL"):
            d_nil = taf_decoder.decode_taf(empty_or_nil)
            self.assertTrue(d_nil.is_nil)
            r_nil = taf_decoder.get_forecast_for_time(d_nil)
            self.assertFalse(r_nil.has_forecast_rain)
            self.assertEqual(r_nil.forecast_wind_str, "NIL")


class TestWindRunwayCadenceAndVerification(_IsolatedPersistenceMixin, unittest.TestCase):
    def test_aip_runways_calm_vrb_gust_variability_and_trend_strip(self):
        # VTBD AIP 03L/21R & 03R/21L (029/209)
        m_029 = database.parse_metar("METAR VTBD 290800Z 02910KT 9999 FEW030 30/20 Q1014 BECMG TL0840 3000 TSRA")
        self.assertFalse(m_029["has_rain"])
        self.assertFalse(m_029["has_ts"])
        self.assertEqual(m_029["visibility_m"], 9999)
        self.assertEqual(m_029["trend_str"], "BECMG TL0840 3000 TSRA")

        v_029 = database.compute_tactical_vector("VTBD", m_029)
        self.assertEqual(v_029["active_runway_ident"], "03L")
        self.assertEqual(v_029["parallel_active_idents"], ["03L", "03R"])
        self.assertEqual(v_029["headwind_kt"], 10.0)
        self.assertEqual(v_029["crosswind_kt"], 0.0)
        self.assertEqual(v_029["crosswind_dir"], "HEAD")
        self.assertNotIn("dbz", v_029)
        self.assertNotIn("eta_minutes", v_029)

        # VTBS AIP 3 parallel runways 01/19, 02L/20R, 02R/20L (014/194)
        m_vtbs = database.parse_metar("METAR VTBS 290800Z 01412KT 9999 FEW025 30/21 Q1014")
        v_vtbs = database.compute_tactical_vector("VTBS", m_vtbs)
        self.assertEqual(v_vtbs["active_runway_ident"], "01")
        self.assertEqual(v_vtbs["parallel_active_idents"], ["01", "02L", "02R"])

        # Calm 00000KT
        m_calm = database.parse_metar("METAR VTBD 290800Z 00000KT 9999 FEW020 28/M02 A2992")
        v_calm = database.compute_tactical_vector("VTBD", m_calm)
        self.assertEqual(m_calm["wind_dir"], "CALM")
        self.assertEqual(v_calm["wind_dir"], "CALM")
        self.assertEqual(v_calm["crosswind_dir"], "CALM")
        self.assertEqual(v_calm["headwind_kt"], 0.0)
        self.assertEqual(v_calm["crosswind_kt"], 0.0)
        self.assertEqual(m_calm["dewpoint_c"], -2)
        self.assertEqual(m_calm["qnh_hpa"], 1013)

        # VRB with gusts
        m_vrb = database.parse_metar("METAR VTSE 290800Z VRB15G25KT 9000 FEW020 28/24 Q1012")
        v_vrb = database.compute_tactical_vector("VTSE", m_vrb)
        self.assertEqual(v_vrb["wind_dir"], "VRB")
        self.assertEqual(v_vrb["crosswind_dir"], "VRB")
        self.assertEqual(v_vrb["max_crosswind_kt"], 15.0)
        self.assertEqual(v_vrb["max_gust_crosswind_kt"], 25.0)

        # Gusts + variability sector across perpendicular crosswind (050V120 around 029 -> max xw at 119 deg == full speed/gust)
        m_gust = database.parse_metar("METAR VTBD 290800Z 08012G24KT 050V120 4000 -TSRA FEW018CB 27/25 Q1010")
        v_gust = database.compute_tactical_vector("VTBD", m_gust)
        self.assertEqual(m_gust["wind_gust_kt"], 24)
        self.assertEqual(m_gust["wind_var_from"], 50)
        self.assertEqual(m_gust["wind_var_to"], 120)
        self.assertIsNotNone(v_gust["gust_headwind_kt"])
        self.assertIsNotNone(v_gust["gust_crosswind_kt"])
        self.assertEqual(v_gust["max_crosswind_kt"], 12.0)
        self.assertEqual(v_gust["max_gust_crosswind_kt"], 24.0)

    def test_real_taf_vs_metar_skill_and_zero_denominator_none(self):
        now_utc = datetime.now(timezone.utc)
        # All stations dry & clear -> hits=0, misses=0, fa=0 -> pod/far/csi must be None (not 100.0)
        with mock.patch("urllib.request.urlopen", side_effect=_build_synthetic_upstream_responder(now_utc, dry_all=True)):
            snap_dry = server.perform_ingest_cycle(force=True)
        cv_dry = snap_dry["current_verification"]
        self.assertEqual(cv_dry["methodology"], "OFFICIAL_TAF_VS_METAR")
        self.assertEqual(cv_dry["hits"], 0)
        self.assertEqual(cv_dry["misses"], 0)
        self.assertEqual(cv_dry["false_alarms"], 0)
        self.assertIsNone(cv_dry["pod_percent"])
        self.assertIsNone(cv_dry["far_percent"])
        self.assertIsNone(cv_dry["csi_percent"])

        # Real mixed hits/misses/false alarms: VTBD hit, VTSP hit, VTSS unforecast rain miss, VTCC false alarm
        t_z = now_utc.strftime("%d%H%M") + "Z"
        v_s = (now_utc - timedelta(hours=1)).strftime("%d%H")
        v_e = (now_utc + timedelta(hours=23)).strftime("%d%H")
        t_i = (now_utc - timedelta(hours=1)).strftime("%d%H00Z")
        snap_mix = database.build_database_snapshot(
            fleet_metars={
                "VTBD": f"METAR VTBD {t_z} 03010KT 4000 TSRA FEW018CB 27/24 Q1012",
                "VTSS": f"METAR VTSS {t_z} 09008KT 7000 -RA FEW020 27/25 Q1012",
                "VTCC": f"METAR VTCC {t_z} 36005KT 9999 FEW030 28/18 Q1016",
            },
            fleet_tafs={
                "VTBD": f"TAF VTBD {t_i} {v_s}/{v_e} 03010KT 9999 TEMPO {v_s}/{v_e} 4000 TSRA FEW018CB",
                "VTSS": f"TAF VTSS {t_i} {v_s}/{v_e} 09008KT 9999 FEW025",
                "VTCC": f"TAF VTCC {t_i} {v_s}/{v_e} 36005KT 9999 TEMPO {v_s}/{v_e} 4000 SHRA FEW018CB",
            },
            now_utc=now_utc,
        )
        cv_mix = snap_mix["current_verification"]
        self.assertEqual(cv_mix["hits"], 1)
        self.assertEqual(cv_mix["misses"], 1)
        self.assertEqual(cv_mix["false_alarms"], 1)
        self.assertEqual(cv_mix["taf_deficits"], 1)
        self.assertAlmostEqual(cv_mix["pod_percent"], 50.0)
        self.assertAlmostEqual(cv_mix["far_percent"], 50.0)
        self.assertAlmostEqual(cv_mix["csi_percent"], 33.3)

    def test_cadence_window_boundaries(self):
        c_2209 = database.get_cadence_status(datetime(2026, 11, 29, 22, 9, 0, tzinfo=timezone.utc))
        self.assertFalse(c_2209["is_active_window"])
        self.assertEqual(c_2209["next_slot_zulu"], "2210Z")

        c_2210 = database.get_cadence_status(datetime(2026, 11, 29, 22, 10, 0, tzinfo=timezone.utc))
        self.assertTrue(c_2210["is_active_window"])
        self.assertEqual(c_2210["next_slot_zulu"], "2240Z")

        c_1210 = database.get_cadence_status(datetime(2026, 11, 29, 12, 10, 0, tzinfo=timezone.utc))
        self.assertTrue(c_1210["is_active_window"])
        self.assertEqual(c_1210["next_slot_zulu"], "2210Z")

        c_2345 = database.get_cadence_status(datetime(2026, 11, 29, 23, 45, 0, tzinfo=timezone.utc))
        self.assertTrue(c_2345["is_active_window"])
        self.assertEqual(c_2345["next_slot_zulu"], "0010Z")


class TestPersistenceSoundingConcurrencyAndArchive(_IsolatedPersistenceMixin, unittest.TestCase):
    def test_read_only_fs_fallback_to_tmp_and_memory_and_wsgi_200(self):
        now_utc = datetime.now(timezone.utc)
        responder = _build_synthetic_upstream_responder(now_utc)

        database.DB_FILE = os.path.join(self._tmpdir.name, "ro_primary", "aerocast_db.json")
        database.ARCHIVE_CSV_FILE = os.path.join(self._tmpdir.name, "ro_primary", "observations_archive.csv")
        orig_atomic = database._atomic_write_json

        def block_primary_atomic(target_path, data):
            if "ro_primary" in os.path.abspath(target_path):
                raise OSError(30, "Read-only file system", target_path)
            return orig_atomic(target_path, data)

        with mock.patch("urllib.request.urlopen", side_effect=responder), \
             mock.patch.object(database, "_atomic_write_json", side_effect=block_primary_atomic):
            code, _, body = _invoke_wsgi("GET", "/api/snapshot?force=1")
            self.assertEqual(code, 200)
            snap = json.loads(body)
            self.assertTrue(snap["is_live"])
            self.assertTrue(os.path.isfile(database._get_fallback_db_path()))
            loaded = database.load_database()
            self.assertEqual(loaded["last_updated_utc"], snap["last_updated_utc"])

        with mock.patch("urllib.request.urlopen", side_effect=responder), \
             mock.patch.object(database, "_atomic_write_json", side_effect=OSError(30, "Read-only FS")):
            code, _, body = _invoke_wsgi("GET", "/api/snapshot?force=1")
            self.assertEqual(code, 200)
            snap_mem = json.loads(body)
            self.assertTrue(snap_mem["is_live"])
            loaded_mem = database.load_database()
            self.assertEqual(loaded_mem["last_updated_utc"], snap_mem["last_updated_utc"])

    def test_open_meteo_sounding_cache_and_offline_resilience(self):
        now_utc = datetime.now(timezone.utc)
        responder = _build_synthetic_upstream_responder(now_utc)

        with mock.patch("urllib.request.urlopen", side_effect=responder) as mocked_open:
            s1 = server.fetch_fleet_sounding(force_refresh=False)
            s2 = server.fetch_fleet_sounding(force_refresh=False)
            self.assertEqual(len(s1), 26)
            self.assertEqual(s1["VTBD"]["cape"], 1450.0)
            self.assertEqual(s1, s2)
            # Second call within 30m TTL must hit sounding_cache (only 1 Open-Meteo call)
            om_calls = [c for c in mocked_open.call_args_list if "open-meteo" in (c[0][0].full_url if hasattr(c[0][0], "full_url") else str(c[0][0]))]
            self.assertEqual(len(om_calls), 1)

        # Offline Open-Meteo returns {} and yields null sounding / pop_percent=None cleanly
        with server.cache_lock:
            server.sounding_cache.clear()
        with mock.patch("urllib.request.urlopen", side_effect=urllib.error.URLError("offline")):
            snap_off = server.perform_ingest_cycle(force=True)
            self.assertFalse(snap_off["sounding_live"])
            self.assertIsNone(snap_off["airports"]["VTBD"]["model_sounding"]["cape"])
            self.assertEqual(snap_off["airports"]["VTBD"]["model_sounding"]["source"], "Unavailable")
            self.assertIsNone(snap_off["airports"]["VTBD"]["tactical_runway_vector"]["pop_percent"])

    def test_csv_archive_dedup_taf_update_monthly_rollover_and_12005kt(self):
        t_nov = datetime(2026, 11, 21, 2, 15, 0, tzinfo=timezone.utc)
        metar_12005 = "METAR VTBD 210200Z 12005KT 9999 FEW030 28/20 Q1018 NOSIG"
        taf_1 = "TAF VTBD 202300Z 2100/2206 08008KT 9999 FEW025"
        taf_2 = "TAF AMD VTBD 210300Z 2103/2206 10010KT 9999 SCT025"

        snap1 = database.build_database_snapshot({"VTBD": metar_12005}, {"VTBD": taf_1}, now_utc=t_nov)
        database.save_database(snap1)
        self.assertEqual(database.append_to_csv_archive(snap1["airports"], t_nov), 0)

        snap2 = database.build_database_snapshot(
            {"VTBD": metar_12005}, {"VTBD": taf_2}, now_utc=t_nov + timedelta(minutes=50), existing_db=snap1
        )
        self.assertEqual(database.append_to_csv_archive(snap2["airports"], t_nov + timedelta(minutes=50)), 1)

        t_dec = datetime(2026, 12, 21, 2, 15, 0, tzinfo=timezone.utc)
        snap3 = database.build_database_snapshot({"VTBD": metar_12005}, {"VTBD": taf_1}, now_utc=t_dec, existing_db=snap2)
        self.assertGreaterEqual(database.append_to_csv_archive(snap3["airports"], t_dec), 1)

        self.assertEqual(database.get_latest_metar_from_archive("VTBD", max_age_hours=48, now_utc=t_dec), metar_12005)
        self.assertIsNone(database.get_latest_metar_from_archive("VTBD", max_age_hours=48, now_utc=t_dec + timedelta(days=5)))

    def test_concurrent_wsgi_and_persistence_requests(self):
        now_utc = datetime.now(timezone.utc)
        responder = _build_synthetic_upstream_responder(now_utc)

        with mock.patch("urllib.request.urlopen", side_effect=responder):
            routes = [
                ("GET", "/api/snapshot?force=1"),
                ("POST", "/api/sync"),
                ("GET", "/api/archive"),
                ("GET", "/api/export_csv"),
                ("GET", "/api/taf/VTSP"),
                ("GET", "/api/metar_history?icao=VTBD&hours=24"),
                ("GET", "/api/cadence"),
                ("GET", "/api/verification_history"),
            ]
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(lambda item: _invoke_wsgi(*item), routes * 2))

            for code, _, body in results:
                self.assertEqual(code, 200)
                self.assertGreater(len(body), 0)

            csv_text = database.export_archive_csv()
            header_count = sum(1 for line in csv_text.splitlines() if line.startswith("fetch_timestamp_utc,"))
            self.assertEqual(header_count, 1)
            loaded = database.load_database()
            self.assertEqual(len(loaded["airports"]), 26)

    def test_offline_failure_never_fabricates_taf_or_poisons_live_timestamp(self):
        t0 = datetime.now(timezone.utc) - timedelta(minutes=40)
        with mock.patch("urllib.request.urlopen", side_effect=_build_synthetic_upstream_responder(t0)):
            snap_ok = server.perform_ingest_cycle(force=True)
        self.assertTrue(snap_ok["is_live"])
        live_ts = snap_ok["last_live_ingest_utc"]

        with mock.patch("urllib.request.urlopen", side_effect=urllib.error.URLError("offline")):
            snap_fail = server.perform_ingest_cycle(force=True)
            self.assertFalse(snap_fail["is_live"])
            self.assertEqual(snap_fail["last_live_ingest_utc"], live_ts)
            self.assertTrue(server.is_snapshot_stale(snap_fail))

            database.DB_FILE = os.path.join(self._tmpdir.name, "empty_db.json")
            database.ARCHIVE_CSV_FILE = os.path.join(self._tmpdir.name, "empty.csv")
            database._IN_MEMORY_FALLBACK.clear()
            database._DB_CACHE.clear()
            taf_nil = server.fetch_live_taf("VTBD", force_refresh=True)
            self.assertFalse(taf_nil["is_live"])
            self.assertEqual(taf_nil["raw_taf"], "TAF VTBD NIL")

        with mock.patch("urllib.request.urlopen", side_effect=_build_synthetic_upstream_responder(datetime.now(timezone.utc))):
            recovered = server.fetch_live_taf("VTBD", force_refresh=False)
            self.assertTrue(recovered["is_live"])
            self.assertIn("VTBD", recovered["raw_taf"])


@unittest.skipUnless(
    os.environ.get("AEROCAST_LIVE") == "1",
    "Set AEROCAST_LIVE=1 (and allow outbound network/localhost bind) for live NOAA + Open-Meteo verification",
)
class TestLiveUpstreamAndServer(_IsolatedPersistenceMixin, unittest.TestCase):
    def test_live_server_noaa_and_open_meteo_2026_11_29_updates(self):
        httpd = server.ThreadingAeroCastServer(("127.0.0.1", 0), server.AeroCastHandler)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/snapshot?force=1",
                headers={"Accept-Encoding": "gzip"},
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.headers.get("Content-Encoding"), "gzip")
                snap = json.loads(gzip.decompress(resp.read()).decode("utf-8"))

            self.assertTrue(snap["is_live"])
            self.assertTrue(snap["metar_live"])
            self.assertTrue(snap["sounding_live"])
            today_utc = datetime.now(timezone.utc)
            self.assertTrue(snap["last_live_ingest_utc"].startswith(today_utc.strftime("%Y-%m-%d")))
            vtbd = snap["airports"]["VTBD"]
            self.assertRegex(vtbd["latest_metar"]["raw_text"], rf"\b{today_utc.strftime('%d')}\d{{4}}Z\b")
            self.assertNotIn("210200Z", vtbd["latest_metar"]["raw_text"])
            self.assertIsNotNone(vtbd["model_sounding"]["cape"])
            self.assertEqual(vtbd["model_sounding"]["source"], "Open-Meteo NWP")

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/metar_history?icao=VTBD&hours=24", timeout=20) as mresp:
                mhist = json.loads(mresp.read().decode("utf-8"))
            self.assertGreaterEqual(mhist["count"], 1)
            self.assertIsInstance(mhist["observations"][0]["visibility_m"], int)
            self.assertIsNotNone(mhist["observations"][0]["matched_taf"])
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
