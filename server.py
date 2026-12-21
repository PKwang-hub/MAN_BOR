#!/usr/bin/env python3
"""
AeroCast-TH Unified Server & WSGI Application
Version 2.2: Scheduled Ingestion (:10Z & :40Z from 2210Z to 1210Z),
Batch METAR/TAF + Open-Meteo Sounding Fetchers, Lean Snapshot API,
HTTP/1.1 Keep-Alive, Gzip Compression, ETag/304 Caching, and WSGI Parity.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import email.utils
import gzip
import hashlib
import hmac
import http.server
import json
import os
import re
import socket
import socketserver
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.parse
import urllib.request

try:
    import database
except ImportError:
    import aerocast_web.database as database

try:
    import taf as taf_mod
except ImportError:
    import aerocast_web.taf as taf_mod

try:
    import metar_history as metar_mod
except ImportError:
    import aerocast_web.metar_history as metar_mod

try:
    import duty_briefing
except ImportError:
    try:
        import aerocast_web.duty_briefing as duty_briefing
    except ImportError:
        duty_briefing = None  # Optional module (may be absent on partial deploys)

try:
    import line_notifier
except ImportError:
    try:
        import aerocast_web.line_notifier as line_notifier
    except ImportError:
        line_notifier = None  # Optional module (may be absent on partial deploys)


PORT = int(os.environ.get("PORT", 8080))
DIRECTORY = os.path.dirname(os.path.abspath(__file__))
TAA_AIRPORTS = database.AIRPORTS_CONFIG

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

STATIC_MIME_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
    ".csv": "text/csv; charset=utf-8",
}
ALLOWED_STATIC_EXTS = {".html", ".css", ".js", ".png", ".jpg", ".jpeg", ".svg", ".ico"}
ALLOWED_STATIC_FILES = {"manifest.json"}
COMPRESSIBLE_CT_PREFIXES = ("text/", "application/json", "application/javascript", "image/svg+xml")
GZIP_MIN_BYTES = 512
SOUNDING_CACHE_TTL_SEC = 1800

taf_cache: Dict[str, Dict[str, Any]] = {}
metar_cache: Dict[str, Dict[str, Any]] = {}
sounding_cache: Dict[str, Any] = {}
cache_lock = threading.Lock()
ingest_lock = threading.Lock()
last_ingested_slot: Optional[str] = None

intl_taf_cache: Dict[str, Dict[str, Any]] = {}
intl_metar_cache: Dict[str, Dict[str, Any]] = {}
intl_sounding_cache: Dict[str, Any] = {}
intl_ingest_lock = threading.Lock()
last_intl_ingested_slot: Optional[str] = None

_airports_cache: Optional[Tuple[int, bytes, str]] = None
_intl_airports_cache: Optional[Tuple[int, bytes, str]] = None


def _current_operational_slot(now_utc: datetime) -> Tuple[str, datetime]:
    """
    Returns (slot_key, slot_start_utc) for the latest :10Z or :40Z operational slot.
    Outside the 2210Z-1210Z operational window, anchors to the 12:10Z closing slot.
    """
    if not database.is_operational_window(now_utc):
        if now_utc.hour > 12 or (now_utc.hour == 12 and now_utc.minute > 10):
            slot_dt = now_utc.replace(hour=12, minute=10, second=0, microsecond=0)
        else:
            slot_dt = (now_utc - timedelta(days=1)).replace(hour=12, minute=10, second=0, microsecond=0)
    else:
        if now_utc.minute >= 40:
            slot_dt = now_utc.replace(minute=40, second=0, microsecond=0)
        elif now_utc.minute >= 10:
            slot_dt = now_utc.replace(minute=10, second=0, microsecond=0)
        else:
            slot_dt = (now_utc - timedelta(hours=1)).replace(minute=40, second=0, microsecond=0)

    return slot_dt.strftime("%Y-%m-%d_%H_%M"), slot_dt


def _resolve_intl_alias(icao: str) -> str:
    code = (icao or "").strip().upper()
    return getattr(database, "INTERNATIONAL_ALIASES", {}).get(code, code)


def fetch_live_taf(icao: str, force_refresh: bool = False) -> dict:
    """
    Fetches live TAF for a single station (with 60s cache ONLY for live responses).
    Never fabricates synthetic TAFs on upstream errors.
    """
    now = datetime.now(timezone.utc)
    icao = _resolve_intl_alias(icao)
    is_intl = database.is_international_icao(icao) if hasattr(database, "is_international_icao") else False
    target_cache = intl_taf_cache if is_intl else taf_cache

    if not force_refresh:
        with cache_lock:
            cache_entry = target_cache.get(icao)
            if (
                cache_entry
                and cache_entry["data"].get("is_live") is True
                and (now - cache_entry["time"]).total_seconds() < 60
            ):
                return cache_entry["data"]

    result = taf_mod.fetch_single_taf(icao, now_utc=now)
    if result.get("is_live") is True:
        with cache_lock:
            target_cache[icao] = {"time": now, "data": result}
    return result


def _fetch_tafs_for_config(
    airports_cfg: List[Dict[str, Any]],
    aliases: Dict[str, str],
    target_cache: Dict[str, Dict[str, Any]],
    cache_key: str,
    is_intl: bool = False,
    force_refresh: bool = False,
) -> dict:
    """
    Fetches latest official TAFs for the configured airports in a single batch HTTP request,
    with a single batch secondary fallback for any missing stations. Never fabricates TAFs.
    """
    now = datetime.now(timezone.utc)
    if not force_refresh:
        with cache_lock:
            cache_entry = target_cache.get(cache_key)
            if (
                cache_entry
                and cache_entry["data"].get("is_live") is True
                and (now - cache_entry["time"]).total_seconds() < 60
            ):
                return cache_entry["data"]

    all_icaos = [a["icao"] for a in airports_cfg]
    query_ids = sorted(set(all_icaos + list(aliases.keys())))
    ids_str = ",".join(query_ids)
    ctx = database.get_ssl_context()
    live_source = "ICAO GTS Network (NOAA AWC)" if is_intl else "ICAO GTS Network (NOAA AWC / TMD Aeromet)"

    best_by_station: Dict[str, str] = {}
    fetch_error = None

    try:
        url = f"https://aviationweather.gov/api/data/taf?ids={ids_str}&format=raw"
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, context=ctx, timeout=12) as resp:
            content = resp.read().decode("utf-8", errors="replace").strip()
            if content:
                best_by_station.update(taf_mod.select_best_tafs_by_icao(content, now_utc=now))
    except Exception as e:
        fetch_error = str(e)
        print(f"Warning: Batch TAF fetch failed (intl={is_intl}): {e}", file=sys.stderr)

    taf_map: Dict[str, str] = {}
    live_icaos = set()
    for code in all_icaos:
        if code in best_by_station:
            taf_map[code] = best_by_station[code]
            live_icaos.add(code)

    for alias, canon in aliases.items():
        if canon not in taf_map and alias in best_by_station:
            taf_map[canon] = re.sub(rf"\b{re.escape(alias)}\b", canon, best_by_station[alias], count=1)
            live_icaos.add(canon)

    missing_canon = [c for c in all_icaos if c not in live_icaos]
    if missing_canon:
        missing_query = list(missing_canon)
        for alias, canon in aliases.items():
            if canon in missing_canon and alias not in missing_query:
                missing_query.append(alias)
        try:
            url_combo = f"https://aviationweather.gov/api/data/metar?ids={','.join(missing_query)}&taf=1&format=raw"
            req_combo = urllib.request.Request(url_combo, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req_combo, context=ctx, timeout=10) as resp:
                content = resp.read().decode("utf-8", errors="replace").strip()
                if content:
                    sec_best = taf_mod.select_best_tafs_by_icao(content, now_utc=now)
                    for code in missing_canon:
                        if code in sec_best:
                            taf_map[code] = sec_best[code]
                            live_icaos.add(code)
                    for alias, canon in aliases.items():
                        if canon in missing_canon and canon not in live_icaos and alias in sec_best:
                            taf_map[canon] = re.sub(rf"\b{re.escape(alias)}\b", canon, sec_best[alias], count=1)
                            live_icaos.add(canon)
        except Exception as e:
            fetch_error = fetch_error or str(e)
            print(f"Warning: Secondary batch TAF fetch failed (intl={is_intl}): {e}", file=sys.stderr)

    for code in all_icaos:
        if code not in taf_map:
            archived = database.get_latest_taf_from_archive(code, is_intl=is_intl)
            taf_map[code] = archived if archived else f"TAF {code} NIL"

    is_live = bool(live_icaos)
    payload: Dict[str, Any] = {
        "is_live": is_live,
        "count": len(taf_map),
        "live_icaos": sorted(live_icaos),
        "source": live_source if is_live else "Local Station TAF Archive",
        "tafs": taf_map,
    }
    if fetch_error and not is_live:
        payload["error"] = fetch_error

    if is_live:
        with cache_lock:
            target_cache[cache_key] = {"time": now, "data": payload}
            for code in live_icaos:
                raw_t = taf_map[code]
                meta = taf_mod.compute_cycle_metadata(raw_t, is_live=True, now_utc=now)
                target_cache[code] = {
                    "time": now,
                    "data": {
                        "icao": code,
                        "raw_taf": raw_t,
                        "is_live": True,
                        "source": live_source,
                        "timestamp_utc": now.isoformat(),
                        "decoded": taf_mod.decode_taf_payload(raw_t, now_utc=now),
                        **meta,
                    },
                }

    return payload


def fetch_fleet_tafs(force_refresh: bool = False) -> dict:
    """Fetches latest official TAFs for all 26 Thai airports in a single batch HTTP request."""
    return _fetch_tafs_for_config(
        database.AIRPORTS_CONFIG,
        getattr(database, "AIRPORTS_ALIASES", {}),
        taf_cache,
        "ALL_FLEET",
        is_intl=False,
        force_refresh=force_refresh,
    )


def fetch_intl_tafs(force_refresh: bool = False) -> dict:
    """Fetches latest official TAFs for all 16 Thai AirAsia international airports."""
    return _fetch_tafs_for_config(
        database.INTERNATIONAL_AIRPORTS_CONFIG,
        {},
        intl_taf_cache,
        "ALL_INTL",
        is_intl=True,
        force_refresh=force_refresh,
    )


def _fetch_metars_for_config(
    airports_cfg: List[Dict[str, Any]],
    aliases: Dict[str, str],
    target_cache: Dict[str, Dict[str, Any]],
    cache_key: str,
    is_intl: bool = False,
    force_refresh: bool = False,
) -> dict:
    """
    Fetches the newest non-NIL official METAR for the configured airports in a single batch request.
    Never caches offline fallbacks for 60s and never drops valid 12005KT / COR reports.
    """
    now = datetime.now(timezone.utc)
    if not force_refresh:
        with cache_lock:
            cache_entry = target_cache.get(cache_key)
            if (
                cache_entry
                and cache_entry["data"].get("is_live") is True
                and (now - cache_entry["time"]).total_seconds() < 60
            ):
                return cache_entry["data"]

    all_icaos = [a["icao"] for a in airports_cfg]
    query_ids = sorted(set(all_icaos + list(aliases.keys())))
    ids_str = ",".join(query_ids)
    ctx = database.get_ssl_context()

    metar_map: Dict[str, str] = {}
    live_icaos = set()
    fetch_error = None

    try:
        url = f"https://aviationweather.gov/api/data/metar?ids={ids_str}&format=raw&hours=24"
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, context=ctx, timeout=12) as resp:
            content = resp.read().decode("utf-8", errors="replace").strip()
            if content:
                metar_map, live_icaos = metar_mod.extract_fleet_metars_from_lines(
                    content.splitlines(), all_icaos, aliases=aliases, now_utc=now
                )
    except Exception as e:
        fetch_error = str(e)
        print(f"Warning: Fleet METAR fetch failed (intl={is_intl}): {e}", file=sys.stderr)

    is_live = bool(live_icaos)

    for code in all_icaos:
        if code not in metar_map or metar_mod.is_nil_report(metar_map[code]):
            last_real = database.get_latest_metar_from_archive(code, is_intl=is_intl)
            if last_real and not metar_mod.is_nil_report(last_real):
                metar_map[code] = last_real
            elif code not in metar_map:
                metar_map[code] = f"METAR {code} NIL"

    payload: Dict[str, Any] = {
        "is_live": is_live,
        "count": len(metar_map),
        "live_icaos": sorted(live_icaos),
        "source": "NOAA Aviation Weather Center Fleet Stream" if is_live else "Local Station Observation Logs",
        "metars": metar_map,
    }
    if fetch_error and not is_live:
        payload["error"] = fetch_error

    if is_live:
        with cache_lock:
            target_cache[cache_key] = {"time": now, "data": payload}

    return payload


def fetch_fleet_metars(force_refresh: bool = False) -> dict:
    """Fetches the newest non-NIL official METAR for all 26 Thai airports."""
    return _fetch_metars_for_config(
        database.AIRPORTS_CONFIG,
        getattr(database, "AIRPORTS_ALIASES", {}),
        metar_cache,
        "ALL",
        is_intl=False,
        force_refresh=force_refresh,
    )


def fetch_intl_metars(force_refresh: bool = False) -> dict:
    """Fetches the newest non-NIL official METAR for all 16 Thai AirAsia international airports."""
    return _fetch_metars_for_config(
        database.INTERNATIONAL_AIRPORTS_CONFIG,
        {},
        intl_metar_cache,
        "ALL_INTL",
        is_intl=True,
        force_refresh=force_refresh,
    )


def _coerce_num(val: Any, digits: int = 1, as_int: bool = False) -> Optional[Any]:
    if val is None or isinstance(val, bool):
        return None
    try:
        fval = float(val)
        return int(round(fval)) if as_int else round(fval, digits)
    except (TypeError, ValueError):
        return None


def _hourly_num(hourly: Dict[str, Any], key: str, idx: int, digits: int = 1, as_int: bool = False) -> Optional[Any]:
    arr = hourly.get(key)
    if isinstance(arr, list) and 0 <= idx < len(arr):
        return _coerce_num(arr[idx], digits=digits, as_int=as_int)
    return None


def _fetch_sounding_for_config(
    airports_cfg: List[Dict[str, Any]],
    target_cache: Dict[str, Any],
    force_refresh: bool = False,
) -> Dict[str, Dict[str, Any]]:
    """
    Fetches live NWP sounding & precipitation probability for the configured airports
    in a single batch Open-Meteo GET request (30-min cache ONLY on live success).
    Returns {} cleanly on offline errors without caching failures.
    """
    now = datetime.now(timezone.utc)
    if not force_refresh:
        with cache_lock:
            if (
                target_cache
                and target_cache.get("is_live") is True
                and (now - target_cache["time"]).total_seconds() < SOUNDING_CACHE_TTL_SEC
            ):
                return target_cache["data"]

    lats = ",".join(str(a["lat"]) for a in airports_cfg)
    lons = ",".join(str(a["lon"]) for a in airports_cfg)
    url = (
        f"https://api.open-meteo.com/v1/forecast?latitude={lats}&longitude={lons}"
        "&hourly=cape,convective_inhibition,total_column_integrated_water_vapour,"
        "precipitation_probability,precipitation"
        "&current=precipitation,rain,showers,weather_code&forecast_days=1&timezone=UTC"
    )
    ctx = database.get_ssl_context()

    try:
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, context=ctx, timeout=10) as resp:
            raw = resp.read().decode("utf-8", errors="replace").strip()
            if not raw:
                return {}
            parsed = json.loads(raw)
    except Exception as e:
        print(f"Warning: Open-Meteo sounding fetch failed: {e}", file=sys.stderr)
        return {}

    entries = parsed if isinstance(parsed, list) else ([parsed] if isinstance(parsed, dict) else [])
    if not entries:
        return {}

    fallback_hour_key = now.strftime("%Y-%m-%dT%H:00")
    sounding_by_icao: Dict[str, Dict[str, Any]] = {}
    has_any_valid = False

    for apt, entry in zip(airports_cfg, entries):
        if not isinstance(entry, dict):
            continue
        hourly = entry.get("hourly") or {}
        current = entry.get("current") or {}
        times = hourly.get("time") or []

        cur_time_str = str(current.get("time") or "")
        target_key = f"{cur_time_str[:13]}:00" if len(cur_time_str) >= 13 else fallback_hour_key

        idx = -1
        if target_key in times:
            idx = times.index(target_key)
        elif fallback_hour_key in times:
            idx = times.index(fallback_hour_key)
        elif times:
            idx = min(now.hour, len(times) - 1)

        cape = _hourly_num(hourly, "cape", idx, digits=1)
        cin = _hourly_num(hourly, "convective_inhibition", idx, digits=1)
        pwat = _hourly_num(hourly, "total_column_integrated_water_vapour", idx, digits=1)
        model_pop = _hourly_num(hourly, "precipitation_probability", idx, as_int=True)

        precip_val = _coerce_num(current.get("precipitation"), digits=2)
        if precip_val is None:
            precip_val = _hourly_num(hourly, "precipitation", idx, digits=2)

        valid_str = str(times[idx]) if 0 <= idx < len(times) else cur_time_str
        valid_time_utc: Optional[str] = None
        if valid_str:
            valid_time_utc = f"{valid_str}:00+00:00" if len(valid_str) == 16 else valid_str

        if any(v is not None for v in (cape, cin, pwat, model_pop, precip_val)):
            has_any_valid = True

        sounding_by_icao[apt["icao"]] = {
            "cape": cape,
            "cin": cin,
            "pwat": pwat,
            "model_pop": model_pop,
            "model_precip_mm": precip_val,
            "valid_time_utc": valid_time_utc,
            "source": "Open-Meteo NWP",
            "is_live": True,
        }

    if not has_any_valid:
        return {}

    with cache_lock:
        target_cache.clear()
        target_cache.update({"time": now, "is_live": True, "data": sounding_by_icao})

    return sounding_by_icao


def fetch_fleet_sounding(force_refresh: bool = False) -> Dict[str, Dict[str, Any]]:
    """Fetches live NWP sounding & precipitation probability for all 26 Thai airports."""
    return _fetch_sounding_for_config(database.AIRPORTS_CONFIG, sounding_cache, force_refresh=force_refresh)


def fetch_intl_sounding(force_refresh: bool = False) -> Dict[str, Dict[str, Any]]:
    """Fetches live NWP sounding & precipitation probability for all 16 Thai AirAsia international airports."""
    return _fetch_sounding_for_config(database.INTERNATIONAL_AIRPORTS_CONFIG, intl_sounding_cache, force_refresh=force_refresh)


def is_snapshot_stale(snap: Optional[dict], max_age_seconds: int = 1500) -> bool:
    """
    Checks if a snapshot is missing, offline/failed (is_live=False), older than max_age_seconds,
    or predates the latest operational :10Z / :40Z cadence slot.
    """
    if not snap or not isinstance(snap, dict):
        return True
    if snap.get("is_live") is False:
        return True

    last_ts = snap.get("last_live_ingest_utc") or snap.get("last_updated_utc")
    if not last_ts:
        return True

    try:
        up_time = datetime.fromisoformat(str(last_ts).replace("Z", "+00:00"))
        if up_time.tzinfo is None:
            up_time = up_time.replace(tzinfo=timezone.utc)
        now_utc = datetime.now(timezone.utc)
        age = (now_utc - up_time).total_seconds()
        if age > max_age_seconds:
            return True
        if database.is_operational_window(now_utc):
            _, slot_start = _current_operational_slot(now_utc)
            if up_time < slot_start:
                return True
        return False
    except Exception:
        return True


def perform_ingest_cycle(force: bool = False) -> dict:
    """
    Executes a serialized parallel ingestion (METAR, TAF, Open-Meteo sounding),
    tactical vector generation, and database persistence cycle.
    Offline failures never poison last_live_ingest_utc or lock stale data as fresh.
    """
    global last_ingested_slot

    with ingest_lock:
        now_utc = datetime.now(timezone.utc)
        slot_key, _ = _current_operational_slot(now_utc)
        existing = database.load_database()

        if not force and existing and not is_snapshot_stale(existing, max_age_seconds=1500):
            if slot_key == last_ingested_slot or last_ingested_slot is None:
                return existing

        with ThreadPoolExecutor(max_workers=3) as pool:
            fut_metar = pool.submit(fetch_fleet_metars, force)
            fut_taf = pool.submit(fetch_fleet_tafs, force)
            fut_sound = pool.submit(fetch_fleet_sounding, force)
            fleet_metar_resp = fut_metar.result()
            fleet_taf_resp = fut_taf.result()
            sounding_by_icao = fut_sound.result()

        fleet_metars = fleet_metar_resp.get("metars", {})
        fleet_tafs = fleet_taf_resp.get("tafs", {})

        metar_live = bool(fleet_metar_resp.get("is_live"))
        live_metar_icaos = list(fleet_metar_resp.get("live_icaos", []))
        live_taf_icaos = list(fleet_taf_resp.get("live_icaos", []))
        sounding_live = bool(sounding_by_icao)
        overall_live = metar_live or bool(live_taf_icaos)
        error_msg = fleet_metar_resp.get("error") or fleet_taf_resp.get("error")

        ingest_meta = {
            "is_live": overall_live,
            "metar_live": metar_live,
            "sounding_live": sounding_live,
            "live_metar_icaos": live_metar_icaos,
            "live_taf_icaos": live_taf_icaos,
            "error": error_msg,
        }

        snapshot = database.build_database_snapshot(
            fleet_metars=fleet_metars,
            fleet_tafs=fleet_tafs,
            now_utc=now_utc,
            existing_db=existing,
            ingest_meta=ingest_meta,
            sounding_by_icao=sounding_by_icao,
        )

        snapshot["is_live"] = overall_live
        snapshot["sounding_live"] = sounding_live
        if overall_live:
            if not snapshot.get("last_live_ingest_utc"):
                snapshot["last_live_ingest_utc"] = now_utc.isoformat()
        else:
            if existing and existing.get("last_live_ingest_utc"):
                snapshot["last_live_ingest_utc"] = existing["last_live_ingest_utc"]
            else:
                snapshot.pop("last_live_ingest_utc", None)
            if error_msg and not snapshot.get("ingest_error"):
                snapshot["ingest_error"] = error_msg

        try:
            database.save_database(snapshot)
        except Exception as e:
            print(f"Warning: Failed to save database snapshot: {e}", file=sys.stderr)

        if overall_live:
            last_ingested_slot = slot_key

        return snapshot


def perform_intl_ingest_cycle(force: bool = False) -> dict:
    """
    Executes an isolated serialized parallel ingestion (METAR, TAF, Open-Meteo sounding)
    for the 16 Thai AirAsia international destinations into aerocast_intl_db.json.
    """
    global last_intl_ingested_slot

    with intl_ingest_lock:
        now_utc = datetime.now(timezone.utc)
        slot_key, _ = _current_operational_slot(now_utc)
        existing = database.load_intl_database()

        if not force and existing and not is_snapshot_stale(existing, max_age_seconds=1500):
            if slot_key == last_intl_ingested_slot or last_intl_ingested_slot is None:
                return existing

        with ThreadPoolExecutor(max_workers=3) as pool:
            fut_metar = pool.submit(fetch_intl_metars, force)
            fut_taf = pool.submit(fetch_intl_tafs, force)
            fut_sound = pool.submit(fetch_intl_sounding, force)
            fleet_metar_resp = fut_metar.result()
            fleet_taf_resp = fut_taf.result()
            sounding_by_icao = fut_sound.result()

        fleet_metars = fleet_metar_resp.get("metars", {})
        fleet_tafs = fleet_taf_resp.get("tafs", {})

        metar_live = bool(fleet_metar_resp.get("is_live"))
        live_metar_icaos = list(fleet_metar_resp.get("live_icaos", []))
        live_taf_icaos = list(fleet_taf_resp.get("live_icaos", []))
        sounding_live = bool(sounding_by_icao)
        overall_live = metar_live or bool(live_taf_icaos)
        error_msg = fleet_metar_resp.get("error") or fleet_taf_resp.get("error")

        ingest_meta = {
            "is_live": overall_live,
            "metar_live": metar_live,
            "sounding_live": sounding_live,
            "live_metar_icaos": live_metar_icaos,
            "live_taf_icaos": live_taf_icaos,
            "error": error_msg,
        }

        snapshot = database.build_database_snapshot(
            fleet_metars=fleet_metars,
            fleet_tafs=fleet_tafs,
            now_utc=now_utc,
            existing_db=existing,
            ingest_meta=ingest_meta,
            sounding_by_icao=sounding_by_icao,
            airports_config=database.INTERNATIONAL_AIRPORTS_CONFIG,
        )

        snapshot["is_live"] = overall_live
        snapshot["sounding_live"] = sounding_live
        if overall_live:
            if not snapshot.get("last_live_ingest_utc"):
                snapshot["last_live_ingest_utc"] = now_utc.isoformat()
        else:
            if existing and existing.get("last_live_ingest_utc"):
                snapshot["last_live_ingest_utc"] = existing["last_live_ingest_utc"]
            else:
                snapshot.pop("last_live_ingest_utc", None)
            if error_msg and not snapshot.get("ingest_error"):
                snapshot["ingest_error"] = error_msg

        try:
            database.save_intl_database(snapshot)
        except Exception as e:
            print(f"Warning: Failed to save international database snapshot: {e}", file=sys.stderr)

        if overall_live:
            last_intl_ingested_slot = slot_key

        return snapshot


def background_cadence_worker():
    """Background daemon to perform ingestion on :10Z and :40Z schedule within operational hours."""
    while True:
        try:
            now_utc = datetime.now(timezone.utc)
            if database.is_operational_window(now_utc):
                snap = database.load_database()
                slot_key, _ = _current_operational_slot(now_utc)
                if is_snapshot_stale(snap, max_age_seconds=1500) or (
                    now_utc.minute in (10, 11, 40, 41) and slot_key != last_ingested_slot
                ):
                    perform_ingest_cycle(force=True)
            time.sleep(25)
        except Exception as e:
            print(f"Warning: Background cadence worker error: {e}", file=sys.stderr)
            time.sleep(30)


def _parse_bool_flag(query: str, name: str) -> bool:
    qs = urllib.parse.parse_qs(query or "")
    val = qs.get(name, ["0"])[0].strip().lower()
    return val in ("1", "true", "yes")


def _extract_taf_icao(clean_path: str, query: str) -> str:
    qs = urllib.parse.parse_qs(query or "")
    icao = qs.get("icao", [""])[0].strip().upper()
    if not icao:
        parts = [p for p in clean_path.strip("/").split("/") if p and p not in ("api", "taf", "taf.py")]
        if parts:
            cand = parts[-1].upper()
            if re.match(r"^[A-Z0-9]{4}$", cand):
                icao = cand
    if len(icao) != 4:
        return "VTBD"
    return _resolve_intl_alias(icao)


def _lean_snapshot(snap: dict) -> dict:
    """Strips embedded history/archive arrays from snapshot for fast dashboard payloads."""
    lean = {
        k: v for k, v in snap.items()
        if k not in ("metar_taf_archive", "verification_history")
    }
    airports = snap.get("airports")
    if isinstance(airports, dict):
        lean["airports"] = {
            icao: {
                fk: fv for fk, fv in adata.items()
                if fk not in ("metar_history", "taf_history")
            }
            for icao, adata in airports.items()
            if isinstance(adata, dict)
        }
    return lean


def _collect_station_extra_tafs(icao: str, force: bool = False) -> Optional[List[str]]:
    all_aliases = getattr(database, "ALL_ALIASES", getattr(database, "AIRPORTS_ALIASES", {}))
    canonical = all_aliases.get((icao or "").upper(), (icao or "").upper())
    is_intl = database.is_international_icao(canonical) if hasattr(database, "is_international_icao") else False
    target_cache = intl_taf_cache if is_intl else taf_cache
    extra: List[str] = []
    with cache_lock:
        entry = target_cache.get(canonical) or target_cache.get(icao)
        if entry and entry.get("data", {}).get("raw_taf"):
            extra.append(entry["data"]["raw_taf"])
    if not extra or force:
        snap = database.load_intl_database() if is_intl else database.load_database()
        apt_tafs = (snap or {}).get("airports", {}).get(canonical, {}).get("taf_history", [])
        if force or not apt_tafs:
            live_t = fetch_live_taf(canonical, force_refresh=force)
            raw_t = (live_t or {}).get("raw_taf")
            if raw_t and raw_t not in extra:
                extra.append(raw_t)
    return extra or None


def _json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _get_airports_bytes_and_etag() -> Tuple[bytes, str]:
    global _airports_cache
    cfg = database.AIRPORTS_CONFIG
    if _airports_cache is None or _airports_cache[0] != id(cfg):
        raw = _json_bytes(cfg)
        etag = f'"{hashlib.sha1(raw).hexdigest()[:16]}"'
        _airports_cache = (id(cfg), raw, etag)
    return _airports_cache[1], _airports_cache[2]


def _get_intl_airports_bytes_and_etag() -> Tuple[bytes, str]:
    global _intl_airports_cache
    cfg = database.INTERNATIONAL_AIRPORTS_CONFIG
    if _intl_airports_cache is None or _intl_airports_cache[0] != id(cfg):
        raw = _json_bytes(cfg)
        etag = f'"{hashlib.sha1(raw).hexdigest()[:16]}"'
        _intl_airports_cache = (id(cfg), raw, etag)
    return _intl_airports_cache[1], _intl_airports_cache[2]


def _normalize_etag(tag: str) -> str:
    t = tag.strip()
    if t.startswith("W/"):
        t = t[2:].strip()
    return t


def _etag_matches(if_none_match: Optional[str], current_etag: str) -> bool:
    if not if_none_match or not current_etag:
        return False
    cur_norm = _normalize_etag(current_etag)
    for part in if_none_match.split(","):
        cand = part.strip()
        if cand == "*" or _normalize_etag(cand) == cur_norm:
            return True
    return False


def _if_modified_since_fresh(if_modified_since: Optional[str], mtime_sec: float) -> bool:
    if not if_modified_since:
        return False
    try:
        ims_dt = email.utils.parsedate_to_datetime(if_modified_since.strip())
        if ims_dt.tzinfo is None:
            ims_dt = ims_dt.replace(tzinfo=timezone.utc)
        return int(mtime_sec) <= int(ims_dt.timestamp())
    except Exception:
        return False


def _accepts_gzip(accept_encoding: Optional[str]) -> bool:
    if not accept_encoding:
        return False
    return bool(re.search(r"\bgzip\b(?!\s*;\s*q=0(?:\.0+)?\b)", accept_encoding, re.IGNORECASE))


def _api_headers(
    content_type: str,
    cache_control: str = "no-store, no-cache, must-revalidate",
    extra: Optional[List[Tuple[str, str]]] = None,
) -> List[Tuple[str, str]]:
    headers: List[Tuple[str, str]] = [
        ("Content-Type", content_type),
        ("Access-Control-Allow-Origin", "*"),
        ("Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
        ("Access-Control-Allow-Headers", "Content-Type, If-None-Match, X-Briefing-Token, X-Line-Signature"),
        ("Cache-Control", cache_control),
    ]
    if "no-store" in cache_control:
        headers.append(("Pragma", "no-cache"))
    if extra:
        headers.extend(extra)
    return headers


def _finalize_response(
    status_line: str,
    headers: List[Tuple[str, str]],
    body: bytes,
    accept_encoding: str = "",
    method: str = "GET",
) -> Tuple[str, List[Tuple[str, str]], bytes]:
    """Applies gzip compression, Vary/Content-Length headers, and HEAD/304/204 semantics."""
    code = int(status_line.split(" ", 1)[0])
    out_headers = [(k, v) for k, v in headers if k.lower() not in ("content-length", "content-encoding")]

    if code in (204, 304):
        return status_line, out_headers, b""

    ct = next((v.lower() for k, v in out_headers if k.lower() == "content-type"), "")
    is_compressible = any(ct.startswith(prefix) for prefix in COMPRESSIBLE_CT_PREFIXES)
    if is_compressible and not any(k.lower() == "vary" for k, _ in out_headers):
        out_headers.append(("Vary", "Accept-Encoding"))

    if code == 200 and is_compressible and len(body) >= GZIP_MIN_BYTES and _accepts_gzip(accept_encoding):
        body = gzip.compress(body, compresslevel=6)
        out_headers.append(("Content-Encoding", "gzip"))

    out_headers.append(("Content-Length", str(len(body))))
    if method.upper() == "HEAD":
        return status_line, out_headers, b""
    return status_line, out_headers, body


MAX_REQUEST_BODY_BYTES = 2 * 1024 * 1024


def _check_briefing_auth(req_headers: Optional[Dict[str, str]], query: str) -> bool:
    secret = os.environ.get("BRIEFING_SECRET", "").strip()
    if not secret:
        return True
    hdr_token = ((req_headers or {}).get("x-briefing-token") or "").strip()
    qs_token = urllib.parse.parse_qs(query or "").get("token", [""])[0].strip()
    candidate = hdr_token or qs_token
    return bool(candidate) and hmac.compare_digest(candidate, secret)


def _derive_public_base_url(req_headers: Optional[Dict[str, str]]) -> str:
    env_base = os.environ.get("PUBLIC_BASE_URL", "").strip().rstrip("/")
    if env_base:
        return env_base
    hdrs = req_headers or {}
    host = (hdrs.get("x-forwarded-host") or hdrs.get("host") or "").strip()
    if not host:
        return ""
    proto = (hdrs.get("x-forwarded-proto") or "").strip() or ("http" if ("127.0.0.1" in host or "localhost" in host) else "https")
    return f"{proto}://{host}"


def _parse_json_body(body_bytes: bytes) -> Dict[str, Any]:
    if not body_bytes:
        return {}
    obj = json.loads(body_bytes.decode("utf-8", errors="replace"))
    return obj if isinstance(obj, dict) else {}


def _dispatch_api_request(
    method: str,
    clean_path: str,
    query: str,
    if_none_match: Optional[str] = None,
    body_bytes: bytes = b"",
    req_headers: Optional[Dict[str, str]] = None,
) -> Optional[Tuple[str, List[Tuple[str, str]], bytes]]:
    """
    Unified API router shared between AeroCastHandler and wsgi_app.
    Returns (status_line, headers, body_bytes) or None if path is a static asset.
    """
    method = (method or "GET").upper()
    if method == "OPTIONS":
        return "204 No Content", _api_headers("text/plain; charset=utf-8"), b""

    if clean_path in ("/api/sync", "/api/ingest"):
        snap = perform_ingest_cycle(force=True)
        out_snap = snap if _parse_bool_flag(query, "full") else _lean_snapshot(snap)
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(out_snap)

    if clean_path in ("/api/snapshot", "/snapshot", "/api/data"):
        force = _parse_bool_flag(query, "force")
        full_mode = _parse_bool_flag(query, "full")
        snap = database.load_database()
        if not snap or force or is_snapshot_stale(snap, max_age_seconds=1500):
            snap = perform_ingest_cycle(force=True)

        etag_raw = f'{snap.get("last_updated_utc", "0")}-{"full" if full_mode else "lean"}'
        etag = f'W/"{etag_raw}"'
        extra = [("ETag", etag)]
        if not force and _etag_matches(if_none_match, etag):
            return "304 Not Modified", _api_headers("application/json; charset=utf-8", cache_control="no-cache", extra=extra), b""

        out_snap = snap if full_mode else _lean_snapshot(snap)
        return "200 OK", _api_headers("application/json; charset=utf-8", cache_control="no-cache", extra=extra), _json_bytes(out_snap)

    if clean_path == "/api/airports":
        body, etag = _get_airports_bytes_and_etag()
        extra = [("ETag", etag)]
        if _etag_matches(if_none_match, etag):
            return "304 Not Modified", _api_headers("application/json; charset=utf-8", cache_control="public, max-age=86400", extra=extra), b""
        return "200 OK", _api_headers("application/json; charset=utf-8", cache_control="public, max-age=86400", extra=extra), body

    if clean_path == "/api/intl/airports":
        body, etag = _get_intl_airports_bytes_and_etag()
        extra = [("ETag", etag)]
        if _etag_matches(if_none_match, etag):
            return "304 Not Modified", _api_headers("application/json; charset=utf-8", cache_control="public, max-age=86400", extra=extra), b""
        return "200 OK", _api_headers("application/json; charset=utf-8", cache_control="public, max-age=86400", extra=extra), body

    if clean_path == "/api/intl/sync" and method == "POST":
        snap = perform_intl_ingest_cycle(force=True)
        out_snap = snap if _parse_bool_flag(query, "full") else _lean_snapshot(snap)
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(out_snap)

    if clean_path == "/api/intl/snapshot":
        force = _parse_bool_flag(query, "force")
        full_mode = _parse_bool_flag(query, "full")
        snap = database.load_intl_database()
        if not snap or force or is_snapshot_stale(snap, max_age_seconds=1500):
            snap = perform_intl_ingest_cycle(force=True)

        etag_raw = f'{snap.get("last_updated_utc", "0")}-intl-{"full" if full_mode else "lean"}'
        etag = f'W/"{etag_raw}"'
        extra = [("ETag", etag)]
        if not force and _etag_matches(if_none_match, etag):
            return "304 Not Modified", _api_headers("application/json; charset=utf-8", cache_control="no-cache", extra=extra), b""

        out_snap = snap if full_mode else _lean_snapshot(snap)
        return "200 OK", _api_headers("application/json; charset=utf-8", cache_control="no-cache", extra=extra), _json_bytes(out_snap)

    if clean_path == "/api/intl/export_csv":
        snap = database.load_intl_database()
        if not snap or is_snapshot_stale(snap, max_age_seconds=1500):
            snap = perform_intl_ingest_cycle(force=True)
        body = database.export_fleet_csv(snap).encode("utf-8")
        extra = [("Content-Disposition", 'attachment; filename="aerocast_intl_fleet_status.csv"')]
        return "200 OK", _api_headers("text/csv; charset=utf-8", extra=extra), body

    if clean_path == "/api/cadence":
        cadence = database.get_cadence_status(datetime.now(timezone.utc))
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(cadence)

    if clean_path in ("/api/export_csv", "/export.csv", "/export_csv"):
        snap = database.load_database()
        if not snap or is_snapshot_stale(snap, max_age_seconds=1500):
            snap = perform_ingest_cycle(force=True)
        body = database.export_fleet_csv(snap).encode("utf-8")
        extra = [("Content-Disposition", 'attachment; filename="aerocast_fleet_status.csv"')]
        return "200 OK", _api_headers("text/csv; charset=utf-8", extra=extra), body

    if clean_path in ("/api/archive_csv", "/api/archive.csv", "/archive.csv", "/api/export_archive_csv"):
        body = database.export_archive_csv().encode("utf-8")
        extra = [("Content-Disposition", 'attachment; filename="aerocast_observations_archive.csv"')]
        return "200 OK", _api_headers("text/csv; charset=utf-8", extra=extra), body

    if clean_path in ("/api/archive", "/api/history", "/api/metar_taf_archive"):
        qs = urllib.parse.parse_qs(query or "")
        target_icao = qs.get("icao", [None])[0]
        snap = database.load_database()
        if not snap or is_snapshot_stale(snap, max_age_seconds=1500):
            snap = perform_ingest_cycle(force=True)

        if target_icao:
            target_icao = target_icao.upper()
            canonical = getattr(database, "AIRPORTS_ALIASES", {}).get(target_icao, target_icao)
            apt_data = snap.get("airports", {}).get(canonical, {})
            payload = {
                "icao": canonical,
                "name": apt_data.get("name", ""),
                "metar_history_count": len(apt_data.get("metar_history", [])),
                "taf_history_count": len(apt_data.get("taf_history", [])),
                "metar_history": apt_data.get("metar_history", []),
                "taf_history": apt_data.get("taf_history", []),
            }
        else:
            archive = snap.get("metar_taf_archive", [])
            payload = {"count": len(archive), "cycles": archive}
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(payload)

    if clean_path in ("/api/verification_history", "/api/verification"):
        snap = database.load_database()
        if not snap or is_snapshot_stale(snap, max_age_seconds=1500):
            snap = perform_ingest_cycle(force=True)
        history = snap.get("verification_history", [])
        payload = {
            "count": len(history),
            "current": snap.get("current_verification", {}),
            "history": history,
        }
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(payload)

    if (
        clean_path in ("/api/taf", "/taf", "/taf.py")
        or clean_path.startswith("/api/taf/")
        or clean_path.startswith("/taf/")
    ):
        icao = _extract_taf_icao(clean_path, query)
        force = _parse_bool_flag(query, "force")
        data = fetch_live_taf(icao, force_refresh=force)
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(data)

    if clean_path in ("/api/metar_history", "/metar_history", "/metar_history.py"):
        qs = urllib.parse.parse_qs(query or "")
        icao = qs.get("icao", ["VTBD"])[0].strip().upper()
        force = _parse_bool_flag(query, "force")
        try:
            hours = max(1, min(72, int(qs.get("hours", ["24"])[0])))
        except Exception:
            hours = 24

        if icao == "ALL":
            data = fetch_fleet_metars(force_refresh=force)
        else:
            icao = _resolve_intl_alias(icao)
            extra_tafs = _collect_station_extra_tafs(icao, force=force)
            data = metar_mod.fetch_station_metar_history(icao, hours=hours, extra_tafs=extra_tafs)

        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(data)

    if clean_path in ("/api/briefing", "/api/briefing/ingest", "/api/briefing/sync_local_calendar", "/api/mel_status", "/api/mel_sync", "/api/briefing/test_line", "/api/briefing/gas_script", "/api/line_webhook"):
        if duty_briefing is None or line_notifier is None:
            return (
                "503 Service Unavailable",
                _api_headers("application/json; charset=utf-8"),
                _json_bytes({"error": "Briefing modules not deployed (duty_briefing.py / line_notifier.py / briefing_catalog.py missing)"}),
            )

    if clean_path == "/api/briefing":
        if not _check_briefing_auth(req_headers, query):
            return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid or missing X-Briefing-Token"})
        qs = urllib.parse.parse_qs(query or "")
        target_date = (qs.get("date", [""])[0] or "").strip() or None
        force = _parse_bool_flag(query, "force")
        sync_local = _parse_bool_flag(query, "sync_local")
        manual_sectors = (qs.get("sectors", [""])[0] or "").strip() or None
        manual_tail = (qs.get("tail", [""])[0] or "").strip() or None

        sync_warning = None
        if sync_local:
            eff_date = target_date or duty_briefing.default_tomorrow_bkk_date()
            ok, _, err = duty_briefing.sync_from_local_gcalendar(eff_date)
            if not ok:
                sync_warning = err

        payload = duty_briefing.assemble_briefing(
            target_date_str=target_date,
            manual_sectors_spec=manual_sectors,
            manual_tail=manual_tail,
            force_refresh=force,
        )
        if sync_warning:
            payload["sync_warning"] = sync_warning
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(payload)

    if clean_path == "/api/briefing/ingest" and method == "POST":
        if not _check_briefing_auth(req_headers, query):
            return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid or missing X-Briefing-Token"})
        try:
            data = _parse_json_body(body_bytes)
        except json.JSONDecodeError as exc:
            return "400 Bad Request", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": f"Invalid JSON: {exc}"})

        target_date = (data.get("target_date") or "").strip() or duty_briefing.default_tomorrow_bkk_date()
        events = data.get("events")
        if not isinstance(events, list):
            return "400 Bad Request", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "events must be a list"})
        source_label = (data.get("source") or "External Ingest").strip()
        duty_briefing.save_schedule_events(target_date, events, source=source_label)

        briefing = duty_briefing.assemble_briefing(
            target_date_str=target_date,
            events=events,
            schedule_source=source_label,
            force_refresh=bool(data.get("force")),
        )
        line_result = None
        if data.get("notify_line"):
            ch_token = (data.get("line_channel_token") or os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "")).strip()
            to_uid = (data.get("line_user_id") or os.environ.get("LINE_USER_ID", "")).strip()
            line_result = line_notifier.push_line_briefing(
                briefing,
                channel_token=ch_token,
                to_user_id=to_uid,
                public_base_url=_derive_public_base_url(req_headers),
            )
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes({"briefing": briefing, "line_result": line_result})

    if clean_path == "/api/briefing/sync_local_calendar" and method == "POST":
        if not _check_briefing_auth(req_headers, query):
            return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid or missing X-Briefing-Token"})
        qs = urllib.parse.parse_qs(query or "")
        try:
            data = _parse_json_body(body_bytes)
        except json.JSONDecodeError:
            data = {}
        target_date = (data.get("target_date") or qs.get("date", [""])[0] or "").strip() or duty_briefing.default_tomorrow_bkk_date()
        ok, _, err = duty_briefing.sync_from_local_gcalendar(target_date)
        briefing = duty_briefing.assemble_briefing(target_date_str=target_date, force_refresh=bool(data.get("force")))
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes({"sync_ok": ok, "sync_error": err, "briefing": briefing})

    if clean_path == "/api/mel_status":
        if not _check_briefing_auth(req_headers, query):
            return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid or missing X-Briefing-Token"})
        qs = urllib.parse.parse_qs(query or "")
        tail = (qs.get("tail", [""])[0] or "").strip().upper() or None
        store = duty_briefing.load_briefing_store()
        if tail:
            payload = duty_briefing.build_aircraft_status(tail, None, store)
        else:
            payload = {
                "mel_updated_utc": store.get("mel_updated_utc"),
                "mel_source": store.get("mel_source"),
                "tails_count": len(store.get("mel_by_tail") or {}),
                "mel_by_tail": store.get("mel_by_tail") or {},
            }
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(payload)

    if clean_path == "/api/mel_sync" and method == "POST":
        if not _check_briefing_auth(req_headers, query):
            return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid or missing X-Briefing-Token"})
        raw_text = ""
        source_label = "Looker Studio Export"
        try:
            parsed_json = _parse_json_body(body_bytes)
            if "raw_text" in parsed_json:
                raw_text = str(parsed_json.get("raw_text") or "")
                source_label = str(parsed_json.get("source") or source_label)
        except json.JSONDecodeError:
            raw_text = body_bytes.decode("utf-8", errors="replace")
        res = duty_briefing.save_mel_import(raw_text, source_label=source_label)
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(res)

    if clean_path == "/api/briefing/test_line" and method == "POST":
        if not _check_briefing_auth(req_headers, query):
            return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid or missing X-Briefing-Token"})
        try:
            data = _parse_json_body(body_bytes)
        except json.JSONDecodeError:
            data = {}
        target_date = (data.get("target_date") or "").strip() or None
        briefing = duty_briefing.assemble_briefing(
            target_date_str=target_date,
            manual_sectors_spec=(data.get("sectors") or "").strip() or None,
            manual_tail=(data.get("tail") or "").strip() or None,
        )
        ch_token = (data.get("line_channel_token") or os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "")).strip()
        to_uid = (data.get("line_user_id") or os.environ.get("LINE_USER_ID", "")).strip()
        res = line_notifier.push_line_briefing(
            briefing,
            channel_token=ch_token,
            to_user_id=to_uid,
            public_base_url=_derive_public_base_url(req_headers),
        )
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(res)

    if clean_path == "/api/briefing/gas_script":
        if not _check_briefing_auth(req_headers, query):
            return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid or missing X-Briefing-Token"})
        qs = urllib.parse.parse_qs(query or "")
        mode = (qs.get("mode", ["ingest"])[0] or "ingest").strip().lower()
        base_url = _derive_public_base_url(req_headers)
        script_txt = line_notifier.generate_google_apps_script(base_url, mode=mode)
        return "200 OK", _api_headers("text/plain; charset=utf-8"), script_txt.encode("utf-8")

    if clean_path == "/api/line_webhook" and method == "POST":
        ch_secret = os.environ.get("LINE_CHANNEL_SECRET", "").strip()
        if ch_secret:
            sig = ((req_headers or {}).get("x-line-signature") or "").strip()
            if not line_notifier.verify_line_signature(body_bytes, sig, ch_secret):
                return "401 Unauthorized", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": "Invalid X-Line-Signature"})
        try:
            payload = _parse_json_body(body_bytes)
        except json.JSONDecodeError as exc:
            return "400 Bad Request", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": f"Invalid JSON: {exc}"})
        ch_token = os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "").strip()
        res = line_notifier.handle_line_webhook_payload(
            payload,
            channel_token=ch_token,
            public_base_url=_derive_public_base_url(req_headers),
        )
        return "200 OK", _api_headers("application/json; charset=utf-8"), _json_bytes(res)

    if clean_path.startswith("/api/"):
        return "404 Not Found", _api_headers("application/json; charset=utf-8"), _json_bytes({"error": f"Unknown endpoint: {clean_path}"})

    return None


def _serve_static_request(
    clean_path: str,
    if_none_match: Optional[str] = None,
    if_modified_since: Optional[str] = None,
) -> Tuple[str, List[Tuple[str, str]], bytes]:
    """Resolves allowed flat static assets with explicit MIME, ETag, Last-Modified, and clean 404."""
    clean_no_slash = (clean_path or "/").strip("/")
    if clean_no_slash in ("", "index", "index.html"):
        target_name = "index.html"
    elif clean_no_slash in ("verification", "verification.html"):
        target_name = "verification.html"
    elif clean_no_slash in ("briefing", "briefing.html"):
        target_name = "briefing.html"
    elif clean_no_slash in ("international", "international.html"):
        target_name = "international.html"
    else:
        target_name = clean_no_slash

    # Strict flat directory check + static asset allowlist (never serve .py, DB, CSV, or unknown paths)
    if "/" in target_name or "\\" in target_name:
        return "404 Not Found", [("Content-Type", "text/plain; charset=utf-8"), ("Cache-Control", "no-store")], b"404 Not Found"

    ext = os.path.splitext(target_name)[1].lower()
    if target_name not in ALLOWED_STATIC_FILES and ext not in ALLOWED_STATIC_EXTS:
        return "404 Not Found", [("Content-Type", "text/plain; charset=utf-8"), ("Cache-Control", "no-store")], b"404 Not Found"

    file_path = os.path.normpath(os.path.join(DIRECTORY, target_name))
    try:
        in_dir = os.path.commonpath([DIRECTORY, file_path]) == DIRECTORY
    except ValueError:
        in_dir = False

    if not in_dir or not os.path.isfile(file_path):
        return "404 Not Found", [("Content-Type", "text/plain; charset=utf-8"), ("Cache-Control", "no-store")], b"404 Not Found"

    stat = os.stat(file_path)
    etag = f'W/"{stat.st_mtime_ns:x}-{stat.st_size:x}"'
    last_mod = email.utils.formatdate(stat.st_mtime, usegmt=True)
    ctype = STATIC_MIME_TYPES.get(ext, "application/octet-stream")
    cache_ctrl = "no-cache" if ext == ".html" else "public, max-age=86400"

    headers = [
        ("Content-Type", ctype),
        ("Cache-Control", cache_ctrl),
        ("ETag", etag),
        ("Last-Modified", last_mod),
    ]

    if _etag_matches(if_none_match, etag) or (not if_none_match and _if_modified_since_fresh(if_modified_since, stat.st_mtime)):
        return "304 Not Modified", headers, b""

    with open(file_path, "rb") as f:
        content = f.read()
    return "200 OK", headers, content


def _handle_request(
    method: str,
    clean_path: str,
    query: str,
    if_none_match: Optional[str] = None,
    if_modified_since: Optional[str] = None,
    accept_encoding: str = "",
    body_bytes: bytes = b"",
    req_headers: Optional[Dict[str, str]] = None,
) -> Tuple[str, List[Tuple[str, str]], bytes]:
    api_res = _dispatch_api_request(
        method,
        clean_path,
        query,
        if_none_match=if_none_match,
        body_bytes=body_bytes,
        req_headers=req_headers,
    )
    if api_res is not None:
        status_line, headers, body = api_res
        return _finalize_response(status_line, headers, body, accept_encoding=accept_encoding, method=method)

    if (method or "GET").upper() not in ("GET", "HEAD"):
        return _finalize_response(
            "404 Not Found",
            [("Content-Type", "text/plain; charset=utf-8"), ("Cache-Control", "no-store")],
            b"404 Not Found",
            accept_encoding=accept_encoding,
            method=method,
        )

    status_line, headers, body = _serve_static_request(
        clean_path, if_none_match=if_none_match, if_modified_since=if_modified_since
    )
    return _finalize_response(status_line, headers, body, accept_encoding=accept_encoding, method=method)


class AeroCastHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    extensions_map = STATIC_MIME_TYPES

    def _send_handled(self, method: str) -> None:
        parsed = urllib.parse.urlparse(self.path)
        body_bytes = b""
        if method in ("POST", "PUT", "PATCH"):
            try:
                content_len = max(0, min(MAX_REQUEST_BODY_BYTES, int(self.headers.get("Content-Length") or 0)))
            except ValueError:
                content_len = 0
            if content_len > 0:
                body_bytes = self.rfile.read(content_len)
        req_hdrs = {k.lower(): v for k, v in self.headers.items()}
        res = _handle_request(
            method=method,
            clean_path=parsed.path,
            query=parsed.query,
            if_none_match=self.headers.get("If-None-Match"),
            if_modified_since=self.headers.get("If-Modified-Since"),
            accept_encoding=self.headers.get("Accept-Encoding", ""),
            body_bytes=body_bytes,
            req_headers=req_hdrs,
        )
        status_line, headers, body = res
        code = int(status_line.split(" ", 1)[0])
        self.send_response(code)
        for k, v in headers:
            self.send_header(k, v)
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_OPTIONS(self):
        self._send_handled("OPTIONS")

    def do_GET(self):
        self._send_handled("GET")

    def do_HEAD(self):
        self._send_handled("HEAD")

    def do_POST(self):
        self._send_handled("POST")


def wsgi_app(environ, start_response):
    method = environ.get("REQUEST_METHOD", "GET").upper()
    raw_path = environ.get("PATH_INFO", "/")
    clean_path = raw_path.split("?")[0]
    query = environ.get("QUERY_STRING", "")

    body_bytes = b""
    if method in ("POST", "PUT", "PATCH") and environ.get("wsgi.input") is not None:
        try:
            content_len = max(0, min(MAX_REQUEST_BODY_BYTES, int(environ.get("CONTENT_LENGTH") or 0)))
        except ValueError:
            content_len = 0
        if content_len > 0:
            body_bytes = environ["wsgi.input"].read(content_len)

    req_hdrs = {}
    for k, v in environ.items():
        if k.startswith("HTTP_"):
            req_hdrs[k[5:].lower().replace("_", "-")] = str(v)

    try:
        status_line, headers, body = _handle_request(
            method=method,
            clean_path=clean_path,
            query=query,
            if_none_match=environ.get("HTTP_IF_NONE_MATCH"),
            if_modified_since=environ.get("HTTP_IF_MODIFIED_SINCE"),
            accept_encoding=environ.get("HTTP_ACCEPT_ENCODING", ""),
            body_bytes=body_bytes,
            req_headers=req_hdrs,
        )
    except Exception as exc:
        print(f"Unhandled WSGI error on {clean_path}: {exc}", file=sys.stderr)
        status_line = "500 Internal Server Error"
        body = _json_bytes({"error": f"{type(exc).__name__}: {exc}", "path": clean_path})
        headers = _api_headers("application/json; charset=utf-8")
        headers.append(("Content-Length", str(len(body))))
    start_response(status_line, headers)
    return [body] if body else []


app = wsgi_app
application = wsgi_app


class ThreadingAeroCastServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def run_server(port: int = PORT) -> None:
    snap_on_boot = database.load_database()
    if not snap_on_boot or is_snapshot_stale(snap_on_boot, max_age_seconds=1500):
        try:
            perform_ingest_cycle(force=True)
        except Exception as e:
            print(f"Initial ingest failed: {e}", file=sys.stderr)

    scheduler_thread = threading.Thread(target=background_cadence_worker, daemon=True)
    scheduler_thread.start()

    local_ip = get_local_ip()
    print("==================================================")
    print("  AeroCast-TH 2.2 Database & Ingestion Server Running")
    print("  Cadence Schedule: :10Z and :40Z (2210Z - 1210Z)")
    print("==================================================")
    print(f"  Local Desktop:  http://localhost:{port}")
    print(f"  Mobile Device:  http://{local_ip}:{port}")
    print("==================================================")
    with ThreadingAeroCastServer(("", port), AeroCastHandler) as httpd:
        httpd.serve_forever()


main = run_server


if __name__ == "__main__":
    run_server()
