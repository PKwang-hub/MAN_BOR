from http.server import BaseHTTPRequestHandler
import json
import os
import re
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    import database
except ImportError:
    import aerocast_web.database as database

try:
    import taf_decoder
except ImportError:
    import aerocast_web.taf_decoder as taf_decoder


USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

METAR_HEADER_RE = re.compile(
    r'^(?:(?:METAR|SPECI)\s+)?(?:COR\s+)?([A-Z0-9]{4})\b',
    re.IGNORECASE,
)


def is_nil_report(raw: str) -> bool:
    return not raw or bool(re.search(r'\bNIL\b', raw.upper()))


def resolve_metar_obs_datetime(raw: str, now_utc: Optional[datetime] = None) -> Optional[datetime]:
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    m = re.search(r'\b(\d{2})(\d{2})(\d{2})Z\b', raw or "")
    if not m:
        return None
    return taf_decoder._resolve_taf_datetime(
        int(m.group(1)), int(m.group(2)), int(m.group(3)), now_utc
    )


def match_metar_station(line: str) -> Optional[str]:
    clean = (line or "").strip().rstrip("=").strip()
    if not clean:
        return None
    upper = clean.upper()
    # Never misread TAF lines as METARs
    if upper.startswith("TAF ") or re.search(r'\b\d{4}/\d{4}\b', upper):
        return None
    m = METAR_HEADER_RE.match(upper)
    if not m:
        return None
    cand = m.group(1)
    if cand in ("METR", "SPEC", "AUTO"):
        return None
    return cand


def _metar_report_rank(line: str) -> int:
    upper = line.upper()
    if re.search(r'\bCOR\b', upper):
        return 2
    if upper.startswith("SPECI"):
        return 1
    return 0


def extract_fleet_metars_from_lines(
    lines: List[str],
    target_icaos: List[str],
    aliases: Optional[Dict[str, str]] = None,
    now_utc: Optional[datetime] = None,
) -> Tuple[Dict[str, str], Set[str]]:
    """
    Selects the newest valid non-NIL METAR per canonical ICAO across all input lines,
    regardless of upstream sort order. Canonical reports beat alias reports on ties.
    """
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    aliases = aliases or {}
    target_set = {c.upper() for c in target_icaos}
    min_dt = datetime.min.replace(tzinfo=timezone.utc)

    best: Dict[str, Tuple[Tuple[datetime, int, int, int], str]] = {}

    for idx, raw_line in enumerate(lines):
        line = (raw_line or "").strip().rstrip("=").strip()
        if not line or is_nil_report(line):
            continue
        station = match_metar_station(line)
        if not station:
            continue

        if station in target_set:
            canon = station
            is_canonical = 1
            out_line = line
        elif station in aliases:
            canon = aliases[station].upper()
            is_canonical = 0
            out_line = re.sub(rf'\b{re.escape(station)}\b', canon, line, count=1)
        else:
            continue

        obs_dt = resolve_metar_obs_datetime(out_line, now_utc) or min_dt
        score = (obs_dt, is_canonical, _metar_report_rank(out_line), -idx)
        prev = best.get(canon)
        if prev is None or score > prev[0]:
            best[canon] = (score, out_line)

    metar_map = {icao: val[1] for icao, val in best.items()}
    return metar_map, set(metar_map.keys())


def load_cached_station_history(icao: str) -> List[str]:
    """
    Retrieves genuine historical METAR observations from database / archive,
    sorted newest-first. Never drops real 12005KT winds.
    """
    icao = icao.upper()
    aliases = getattr(database, "ALL_ALIASES", getattr(database, "AIRPORTS_ALIASES", {}))
    canonical = aliases.get(icao, icao)
    is_intl = database.is_international_icao(canonical) if hasattr(database, "is_international_icao") else False
    now_utc = datetime.now(timezone.utc)
    min_dt = datetime.min.replace(tzinfo=timezone.utc)

    if is_intl:
        d = database.load_intl_database() if hasattr(database, "load_intl_database") else None
    else:
        d = database.load_database() if hasattr(database, "load_database") else None
        if not d:
            db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "aerocast_db.json")
            if os.path.exists(db_path):
                try:
                    with open(db_path, "r", encoding="utf-8") as f:
                        d = json.load(f)
                except Exception:
                    d = None

    candidates: Dict[str, Tuple[datetime, str]] = {}
    if d and isinstance(d, dict):
        apt = d.get("airports", {}).get(canonical, {})
        hist = list(apt.get("metar_history", []))
        latest_m = apt.get("latest_metar", {})
        if isinstance(latest_m, dict) and latest_m.get("raw_text"):
            hist.append({
                "raw_text": latest_m["raw_text"],
                "fetched_at_utc": d.get("last_live_ingest_utc") or d.get("last_updated_utc", ""),
            })

        for r in hist:
            raw = (r.get("raw_text") or "").strip() if isinstance(r, dict) else ""
            if not raw or is_nil_report(raw):
                continue
            obs_dt = resolve_metar_obs_datetime(raw, now_utc)
            if obs_dt is None and isinstance(r, dict) and r.get("fetched_at_utc"):
                try:
                    obs_dt = datetime.fromisoformat(str(r["fetched_at_utc"]).replace("Z", "+00:00"))
                except Exception:
                    obs_dt = None
            sort_dt = obs_dt or min_dt
            prev = candidates.get(raw)
            if prev is None or sort_dt > prev[0]:
                candidates[raw] = (sort_dt, raw)

    ordered = sorted(candidates.values(), key=lambda item: item[0], reverse=True)
    records = [item[1] for item in ordered]

    if not records and hasattr(database, "get_latest_metar_from_archive"):
        archived = database.get_latest_metar_from_archive(canonical, is_intl=is_intl)
        if archived and not is_nil_report(archived):
            records.append(archived)

    return records


def _parse_metar_observation(
    raw: str,
    icao: str = "",
    now_utc: Optional[datetime] = None,
    existing_db: Optional[Dict[str, Any]] = None,
    extra_tafs: Optional[List[str]] = None,
    is_intl: Optional[bool] = None,
) -> dict:
    ref_now = now_utc or datetime.now(timezone.utc)
    parsed = database.parse_metar(raw, now_utc=ref_now)
    has_rain = bool(parsed["has_rain"])
    has_ts = bool(parsed["has_ts"])
    has_mist = bool(parsed["has_mist_fog"] or parsed["has_reduced_vis"])

    if has_rain:
        wx_desc = f"Rain ({', '.join(parsed['rain_phenomena'])})"
    elif parsed["vicinity_phenomena"]:
        wx_desc = f"Vicinity ({', '.join(parsed['vicinity_phenomena'])})"
    elif has_mist:
        cause = parsed["reduced_vis_cause"] or ", ".join(parsed["mist_phenomena"])
        wx_desc = f"Reduced Vis ({cause})"
    else:
        wx_desc = "VMC / Clear"

    matched_taf = (
        database.verify_observation_against_history(
            icao, parsed, now_utc=ref_now, existing_db=existing_db, extra_tafs=extra_tafs, is_intl=is_intl
        )
        if icao
        else None
    )

    return {
        "timestamp_zulu": parsed["timestamp_zulu"],
        "observation_utc": parsed.get("observation_utc"),
        "raw_text": raw,
        "weather_summary": wx_desc,
        "weather_phenomena": parsed.get("weather_tokens", []),
        "has_rain": has_rain,
        "has_ts": has_ts,
        "has_mist": has_mist,
        "visibility_m": int(parsed["visibility_m"]),
        "matched_taf": matched_taf,
    }


def fetch_station_metar_history(
    icao: str,
    hours: int = 24,
    now_utc: Optional[datetime] = None,
    extra_tafs: Optional[List[str]] = None,
) -> dict:
    """Fetches past `hours` METAR/SPECI observations for a single station, sorted newest-first with time-matched TAF audit."""
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)

    icao = icao.upper()
    aliases = getattr(database, "ALL_ALIASES", getattr(database, "AIRPORTS_ALIASES", {}))
    canonical = aliases.get(icao, icao)
    is_intl = database.is_international_icao(canonical) if hasattr(database, "is_international_icao") else False
    out_icao = canonical if is_intl else icao
    query_icaos = [canonical]
    if not is_intl:
        if icao != canonical:
            query_icaos.append(icao)
        for a_code, a_canon in aliases.items():
            if a_canon == canonical and a_code not in query_icaos:
                query_icaos.append(a_code)
    ctx = database.get_ssl_context()

    raw_candidates: List[str] = []
    is_live = False
    fetch_error = None

    def _collect_lines(text: str):
        for raw_line in text.splitlines():
            line = raw_line.strip().rstrip("=").strip()
            if not line or is_nil_report(line):
                continue
            st = match_metar_station(line)
            if st in query_icaos:
                if st != out_icao:
                    line = re.sub(rf'\b{re.escape(st)}\b', out_icao, line, count=1)
                raw_candidates.append(line)

    # 1. Primary: historical raw feed from aviationweather.gov
    try:
        url = f"https://aviationweather.gov/api/data/metar?ids={','.join(query_icaos)}&hours={hours}&format=raw"
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, context=ctx, timeout=10) as resp:
            content = resp.read().decode("utf-8", errors="replace").strip()
            if content:
                _collect_lines(content)
                if raw_candidates:
                    is_live = True
    except Exception as e:
        fetch_error = str(e)
        print(f"Warning: Primary METAR history fetch failed for {icao}: {e}", file=sys.stderr)

    # 2. Secondary: combined endpoint
    if not raw_candidates:
        try:
            url_combo = f"https://aviationweather.gov/api/data/metar?ids={','.join(query_icaos)}&taf=1&format=raw"
            req_combo = urllib.request.Request(url_combo, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req_combo, context=ctx, timeout=8) as resp:
                content = resp.read().decode("utf-8", errors="replace").strip()
                if content:
                    _collect_lines(content)
                    if raw_candidates:
                        is_live = True
        except Exception as e:
            fetch_error = fetch_error or str(e)
            print(f"Warning: Secondary METAR history fetch failed for {icao}: {e}", file=sys.stderr)

    # 3. Tertiary: VATSIM live ICAO feed backup
    if not raw_candidates:
        try:
            v_url = f"https://metar.vatsim.net/metar.php?id={canonical}"
            v_req = urllib.request.Request(v_url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(v_req, context=ctx, timeout=5) as v_resp:
                v_text = v_resp.read().decode("utf-8", errors="replace").strip()
                if v_text:
                    _collect_lines(v_text)
                    if raw_candidates:
                        is_live = True
        except Exception as e:
            fetch_error = fetch_error or str(e)
            print(f"Warning: VATSIM METAR fetch failed for {icao}: {e}", file=sys.stderr)

    if raw_candidates:
        min_dt = datetime.min.replace(tzinfo=timezone.utc)
        dedup: Dict[str, Tuple[Tuple[datetime, int, int], str]] = {}
        for idx, line in enumerate(raw_candidates):
            dt = resolve_metar_obs_datetime(line, now_utc) or min_dt
            key = " ".join(line.split())
            score = (dt, _metar_report_rank(line), -idx)
            if key not in dedup or score > dedup[key][0]:
                dedup[key] = (score, line)
        records = [item[1] for item in sorted(dedup.values(), key=lambda x: x[0], reverse=True)]
    else:
        records = load_cached_station_history(icao)

    existing_db = (
        (database.load_intl_database() if hasattr(database, "load_intl_database") else None)
        if is_intl
        else (database.load_database() if hasattr(database, "load_database") else None)
    )
    parsed_obs = [
        _parse_metar_observation(
            raw, icao=canonical, now_utc=now_utc, existing_db=existing_db, extra_tafs=extra_tafs, is_intl=is_intl
        )
        for raw in records
    ]

    verified = [o["matched_taf"] for o in parsed_obs if o.get("matched_taf")]
    v_hits = sum(1 for m in verified if m["verdict"] == "FORECAST_HIT")
    v_misses = sum(1 for m in verified if m["verdict"] == "TAF_DEFICIT")
    v_fa = sum(1 for m in verified if m["verdict"] == "TAF_FALSE_ALARM")
    v_cn = sum(1 for m in verified if m["verdict"] in ("MATCHED", "UNFORECAST_LOW_VIS"))
    v_matched = sum(1 for m in verified if m["verdict"] in ("MATCHED", "FORECAST_HIT"))
    verification_summary = {
        "verified_count": len(verified),
        "hits": v_hits,
        "misses": v_misses,
        "false_alarms": v_fa,
        "correct_negatives": v_cn,
        "consistency_percent": round(v_matched / len(verified) * 100, 1) if verified else None,
    }

    payload = {
        "icao": out_icao,
        "is_live": is_live,
        "source": "NOAA Aviation Weather Center Live GTS Stream" if is_live else "Local Station Observation Log",
        "count": len(parsed_obs),
        "observations": parsed_obs,
        "verification_summary": verification_summary,
    }
    if fetch_error and not is_live:
        payload["error"] = fetch_error
    return payload


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        params = urllib.parse.parse_qs(parsed.query)
        icao = params.get("icao", ["VTBD"])[0].upper()
        try:
            hours = max(1, min(72, int(params.get("hours", ["24"])[0])))
        except Exception:
            hours = 24

        now_utc = datetime.now(timezone.utc)
        if icao == "ALL":
            thai_icaos = [a["icao"] for a in database.AIRPORTS_CONFIG]
            aliases = getattr(database, "AIRPORTS_ALIASES", {"VTSK": "VTSF", "VTSN": "VTSC"})
            query_ids = sorted(set(thai_icaos + list(aliases.keys())))

            metar_map: Dict[str, str] = {}
            is_live = False
            fetch_error = None
            try:
                url = f"https://aviationweather.gov/api/data/metar?ids={','.join(query_ids)}&format=raw&hours=24"
                req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
                with urllib.request.urlopen(req, context=database.get_ssl_context(), timeout=12) as resp:
                    content = resp.read().decode("utf-8", errors="replace").strip()
                    if content:
                        metar_map, live_set = extract_fleet_metars_from_lines(
                            content.splitlines(), thai_icaos, aliases=aliases, now_utc=now_utc
                        )
                        is_live = bool(live_set)
            except Exception as e:
                fetch_error = str(e)
                print(f"Warning: Fleet METAR fetch failed: {e}", file=sys.stderr)

            for code in thai_icaos:
                if code not in metar_map:
                    hist = load_cached_station_history(code)
                    if hist:
                        metar_map[code] = hist[0]
                    else:
                        metar_map[code] = f"METAR {code} NIL"

            payload = {
                "is_live": is_live,
                "count": len(metar_map),
                "source": "NOAA Aviation Weather Center Fleet Stream" if is_live else "Local Station Observation Logs",
                "metars": metar_map,
            }
            if fetch_error and not is_live:
                payload["error"] = fetch_error
        else:
            payload = fetch_station_metar_history(icao, hours=hours, now_utc=now_utc)

        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        self.send_header("Pragma", "no-cache")
        self.end_headers()
        self.wfile.write(body)
