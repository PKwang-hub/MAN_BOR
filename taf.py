from http.server import BaseHTTPRequestHandler
import json
import re
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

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


def compute_cycle_metadata(taf_text: str, is_live: bool = False, now_utc: Optional[datetime] = None) -> dict:
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    cur_hour = now_utc.hour
    cur_min = now_utc.minute

    if 5 <= cur_hour < 11:
        active_cycle_h = 5
        next_cycle_hour = 11
    elif 11 <= cur_hour < 17:
        active_cycle_h = 11
        next_cycle_hour = 17
    elif 17 <= cur_hour < 23:
        active_cycle_h = 17
        next_cycle_hour = 23
    else:
        active_cycle_h = 23
        next_cycle_hour = 5

    match = re.search(r'\b\d{2}(\d{4})Z\b', taf_text or "")
    if match and (is_live or "NIL" not in (taf_text or "").upper()):
        issue_hhmm = match.group(1)
    else:
        issue_hhmm = f"{active_cycle_h:02d}00"

    is_amended = "AMD" in (taf_text or "").upper()

    if next_cycle_hour > cur_hour:
        mins_remaining = (next_cycle_hour - cur_hour) * 60 - cur_min
    else:
        mins_remaining = (next_cycle_hour + 24 - cur_hour) * 60 - cur_min

    hours_rem = mins_remaining // 60
    mins_rem = mins_remaining % 60

    return {
        "issue_cycle_zulu": f"{issue_hhmm}Z",
        "is_amended": is_amended,
        "next_cycle_zulu": f"{next_cycle_hour:02d}00Z",
        "next_cycle_countdown": f"{hours_rem}h {mins_rem}m",
    }


def split_taf_bulletins(content: str) -> List[str]:
    """
    Splits raw AWC text into individual TAF bulletin strings.
    Prevents concatenating multiple TAF bulletins (or METAR lines) into one corrupted string.
    """
    if not content:
        return []

    bulletins: List[List[str]] = []
    current: List[str] = []

    for raw_line in content.splitlines():
        line = raw_line.strip().rstrip("=").strip()
        if not line:
            continue

        upper = line.upper()

        # Stop/skip METAR or SPECI lines (e.g., from combined metar?taf=1 endpoint)
        if re.match(r'^(?:METAR|SPECI)\b', upper) or (
            not upper.startswith("TAF")
            and re.match(r'^[A-Z0-9]{4}\s+\d{6}Z\s+(?!\d{4}/\d{4}\b)', upper)
        ):
            if current:
                bulletins.append(current)
                current = []
            continue

        # Start of a new TAF bulletin
        if re.match(r'^TAF\b', upper) or re.match(r'^[A-Z0-9]{4}\s+\d{6}Z\s+\d{4}/\d{4}\b', upper):
            if current:
                bulletins.append(current)
            current = [line]
        elif current:
            current.append(line)

    if current:
        bulletins.append(current)

    return [" ".join(" ".join(b).split()) for b in bulletins if b]


def _parse_taf_header_meta(bulletin: str, now_utc: datetime) -> Tuple[Optional[str], Optional[datetime], int, bool]:
    """Extracts (icao, issue_dt, modifier_rank, is_nil) from a single TAF bulletin."""
    tokens = bulletin.upper().split()
    idx = 0
    is_amd = False
    is_cor = False
    while idx < len(tokens) and tokens[idx] in ("TAF", "AMD", "COR"):
        if tokens[idx] == "AMD":
            is_amd = True
        elif tokens[idx] == "COR":
            is_cor = True
        idx += 1

    icao = None
    if idx < len(tokens) and re.match(r'^[A-Z0-9]{4}$', tokens[idx]) and tokens[idx] not in ("NIL", "CNL"):
        icao = tokens[idx]
        idx += 1

    issue_dt = None
    if idx < len(tokens):
        m = re.match(r'^(\d{2})(\d{2})(\d{2})Z$', tokens[idx])
        if m:
            issue_dt = taf_decoder._resolve_taf_datetime(
                int(m.group(1)), int(m.group(2)), int(m.group(3)), now_utc
            )

    is_nil = bool(re.search(r'\b(NIL|CNL)\b', bulletin.upper()))
    mod_rank = 2 if is_cor else (1 if is_amd else 0)
    return icao, issue_dt, mod_rank, is_nil


def select_best_tafs_by_icao(content: str, now_utc: Optional[datetime] = None) -> Dict[str, str]:
    """
    Parses multi-station / multi-bulletin raw TAF text and selects the newest valid non-NIL
    bulletin per station ICAO.
    """
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)

    bulletins = split_taf_bulletins(content)
    best: Dict[str, Tuple[Tuple[datetime, int, int], str]] = {}
    min_dt = datetime.min.replace(tzinfo=timezone.utc)

    for idx, b in enumerate(bulletins):
        icao, issue_dt, mod_rank, is_nil = _parse_taf_header_meta(b, now_utc)
        if not icao or is_nil:
            continue
        score = (issue_dt or min_dt, mod_rank, idx)
        prev = best.get(icao)
        if prev is None or score > prev[0]:
            best[icao] = (score, b)

    return {icao: val[1] for icao, val in best.items()}


def decode_taf_payload(raw_taf: str, now_utc: Optional[datetime] = None) -> Optional[dict]:
    return database.decode_taf_payload(raw_taf, now_utc=now_utc)


def fetch_single_taf(icao: str, now_utc: Optional[datetime] = None) -> dict:
    """
    Fetches live TAF for a single station from NOAA AWC (primary + secondary combined endpoint),
    falling back strictly to verified archived TAFs or explicit NIL (never synthetic TAFs).
    """
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)

    icao = icao.upper()
    aliases = getattr(database, "ALL_ALIASES", getattr(database, "AIRPORTS_ALIASES", {}))
    canonical = aliases.get(icao, icao)
    is_intl = database.is_international_icao(canonical) if hasattr(database, "is_international_icao") else False
    query_icaos = [canonical]
    if not is_intl:
        if icao != canonical:
            query_icaos.append(icao)
        for a_code, a_canon in aliases.items():
            if a_canon == canonical and a_code not in query_icaos:
                query_icaos.append(a_code)
    ctx = database.get_ssl_context()

    raw_taf = ""
    is_live = False
    fetch_error = None

    # 1. Primary AWC TAF endpoint
    try:
        url = f"https://aviationweather.gov/api/data/taf?ids={','.join(query_icaos)}&format=raw"
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, context=ctx, timeout=8) as resp:
            content = resp.read().decode("utf-8", errors="replace").strip()
            if content:
                best_map = select_best_tafs_by_icao(content, now_utc=now_utc)
                cand = best_map.get(icao) or best_map.get(canonical)
                if cand:
                    raw_taf = cand
                    is_live = True
    except Exception as e:
        fetch_error = str(e)
        print(f"Warning: Primary TAF fetch failed for {icao}: {e}", file=sys.stderr)

    # 2. Secondary AWC combined METAR+TAF endpoint
    if not raw_taf:
        try:
            url_combo = f"https://aviationweather.gov/api/data/metar?ids={','.join(query_icaos)}&taf=1&format=raw"
            req_combo = urllib.request.Request(url_combo, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req_combo, context=ctx, timeout=8) as resp:
                content = resp.read().decode("utf-8", errors="replace").strip()
                if content:
                    best_map = select_best_tafs_by_icao(content, now_utc=now_utc)
                    cand = best_map.get(icao) or best_map.get(canonical)
                    if cand:
                        raw_taf = cand
                        is_live = True
        except Exception as e:
            fetch_error = fetch_error or str(e)
            print(f"Warning: Secondary TAF fetch failed for {icao}: {e}", file=sys.stderr)

    # 3. Fallback to real persisted archive (never fabricate fake TAFs)
    source = "ICAO GTS Network (NOAA AWC)" if is_intl else "ICAO GTS Network (NOAA AWC / TMD Aeromet)"
    if not raw_taf:
        archived = database.get_latest_taf_from_archive(icao)
        if not archived and canonical != icao:
            archived = database.get_latest_taf_from_archive(canonical)
        if archived:
            raw_taf = archived
            source = "Local Station TAF Archive"
        else:
            raw_taf = f"TAF {canonical if is_intl else icao} NIL"
            source = "No Live TAF Available"
        is_live = False

    if is_intl and icao != canonical and raw_taf:
        raw_taf = re.sub(rf"\b{re.escape(icao)}\b", canonical, raw_taf, count=1)

    decoded_payload = decode_taf_payload(raw_taf, now_utc=now_utc)
    meta = compute_cycle_metadata(raw_taf, is_live=is_live, now_utc=now_utc)
    payload = {
        "icao": canonical if is_intl else icao,
        "raw_taf": raw_taf,
        "is_live": is_live,
        "source": source,
        "timestamp_utc": now_utc.isoformat(),
        "decoded": decoded_payload,
        **meta,
    }
    if fetch_error and not is_live:
        payload["error"] = fetch_error
    return payload


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        params = urllib.parse.parse_qs(parsed.query)

        icao = params.get("icao", [""])[0].strip().upper()
        if not icao:
            parts = [p for p in parsed.path.strip("/").split("/") if p and p not in ("api", "taf", "taf.py")]
            if parts:
                cand = parts[-1].upper()
                if re.match(r'^[A-Z0-9]{4}$', cand):
                    icao = cand
        if not icao or len(icao) != 4:
            icao = "VTBD"

        payload = fetch_single_taf(icao)
        body = json.dumps(payload, indent=2).encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        self.send_header("Pragma", "no-cache")
        self.end_headers()
        self.wfile.write(body)
