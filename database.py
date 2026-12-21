#!/usr/bin/env python3
"""
AeroCast Database & Ingestion Engine
Manages aerocast_db.json: fast snapshot cache, scheduled :10Z/:40Z ingestion,
tactical runway vector calculation, low-visibility alert (<5000m),
and historical ground-truth verification persistence.
"""

import os
import io
import csv
import json
import re
import math
import ssl
import hashlib
import tempfile
import threading
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Any, Optional, Tuple

try:
    import taf_decoder
except ImportError:
    import aerocast_web.taf_decoder as taf_decoder

DIRECTORY = os.path.dirname(os.path.abspath(__file__))
DB_FILE = os.path.join(DIRECTORY, "aerocast_db.json")
INTL_DB_FILE = os.path.join(DIRECTORY, "aerocast_intl_db.json")
ARCHIVE_CSV_FILE = os.path.join(DIRECTORY, "observations_archive.csv")

DB_LOCK = threading.RLock()
_FALLBACK_DIR = os.path.join(tempfile.gettempdir(), "aerocast_web")
_IN_MEMORY_FALLBACK: Dict[str, Dict[str, Any]] = {}
_DB_CACHE: Dict[str, Tuple[int, int, Dict[str, Any]]] = {}
_SSL_CONTEXT: Optional[ssl.SSLContext] = None


def get_ssl_context() -> ssl.SSLContext:
    """Shared SSL context for upstream NOAA / Open-Meteo HTTPS requests."""
    global _SSL_CONTEXT
    if _SSL_CONTEXT is None:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        _SSL_CONTEXT = ctx
    return _SSL_CONTEXT


AIRPORTS_CONFIG = [
    # Bangkok Metropolitan
    {
        "icao": "VTBD", "name": "Don Mueang (DMK)", "region": "Bangkok",
        "rwy": 209, "rwy_ident": "03L/21R & 03R/21L",
        "rwy_dimensions": "3,700m x 60m / 3,500m x 45m",
        "rwy_ends": [{"ident": "21R", "heading": 209}, {"ident": "03L", "heading": 29}],
        "runways": [
            {"ident": "03L/21R", "dimensions": "3,700m x 60m", "ends": [{"ident": "21R", "heading": 209}, {"ident": "03L", "heading": 29}]},
            {"ident": "03R/21L", "dimensions": "3,500m x 45m", "ends": [{"ident": "21L", "heading": 209}, {"ident": "03R", "heading": 29}]},
        ],
        "radar": "Nearest: Suvarnabhumi TMD Radar (28 km SE)",
        "radar_name": "Nearest: Suvarnabhumi TMD Radar (28 km SE)",
        "radar_url": "https://weather.tmd.go.th/svp240loop.php",
        "is_neighbor_radar": True,
        "lat": 13.9126, "lon": 100.6067,
    },
    {
        "icao": "VTBS", "name": "Suvarnabhumi (BKK)", "region": "Bangkok",
        "rwy": 194, "rwy_ident": "01/19, 02L/20R & 02R/20L",
        "rwy_dimensions": "4,000m x 60m (01/19, 02L/20R) / 3,700m x 60m (02R/20L)",
        "rwy_ends": [{"ident": "19", "heading": 194}, {"ident": "01", "heading": 14}],
        "runways": [
            {"ident": "01/19", "dimensions": "4,000m x 60m", "ends": [{"ident": "19", "heading": 194}, {"ident": "01", "heading": 14}]},
            {"ident": "02L/20R", "dimensions": "4,000m x 60m", "ends": [{"ident": "20R", "heading": 194}, {"ident": "02L", "heading": 14}]},
            {"ident": "02R/20L", "dimensions": "3,700m x 60m", "ends": [{"ident": "20L", "heading": 194}, {"ident": "02R", "heading": 14}]},
        ],
        "radar": "On-field: Suvarnabhumi TMD Radar",
        "radar_name": "On-field: Suvarnabhumi TMD Radar",
        "radar_url": "https://weather.tmd.go.th/svp240loop.php",
        "is_neighbor_radar": False,
        "lat": 13.6858, "lon": 100.7489,
    },
    # Northern Region
    {
        "icao": "VTCC", "name": "Chiang Mai (CNX)", "region": "Northern Region",
        "rwy": 180, "rwy_ident": "18/36", "rwy_dimensions": "3,400m x 45m",
        "rwy_ends": [{"ident": "18", "heading": 180}, {"ident": "36", "heading": 360}],
        "runways": [{"ident": "18/36", "dimensions": "3,400m x 45m", "ends": [{"ident": "18", "heading": 180}, {"ident": "36", "heading": 360}]}],
        "radar": "Regional: Chiang Mai Omkoi TMD Radar (~100 km SW)",
        "radar_name": "Regional: Chiang Mai Omkoi TMD Radar (~100 km SW)",
        "radar_url": "https://weather.tmd.go.th/omkLoop.php",
        "is_neighbor_radar": True,
        "lat": 18.7668, "lon": 98.9626,
    },
    {
        "icao": "VTCT", "name": "Chiang Rai (CEI)", "region": "Northern Region",
        "rwy": 210, "rwy_ident": "03/21", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "21", "heading": 210}, {"ident": "03", "heading": 30}],
        "runways": [{"ident": "03/21", "dimensions": "3,000m x 45m", "ends": [{"ident": "21", "heading": 210}, {"ident": "03", "heading": 30}]}],
        "radar": "On-field: Chiang Rai TMD Radar",
        "radar_name": "On-field: Chiang Rai TMD Radar",
        "radar_url": "https://weather.tmd.go.th/criloop.php",
        "is_neighbor_radar": False,
        "lat": 19.9522, "lon": 99.8828,
    },
    {
        "icao": "VTCN", "name": "Nan Nakhon (NNT)", "region": "Northern Region",
        "rwy": 200, "rwy_ident": "02/20", "rwy_dimensions": "2,075m x 45m",
        "rwy_ends": [{"ident": "20", "heading": 200}, {"ident": "02", "heading": 20}],
        "runways": [{"ident": "02/20", "dimensions": "2,075m x 45m", "ends": [{"ident": "20", "heading": 200}, {"ident": "02", "heading": 20}]}],
        "radar": "Regional: Nan TMD Radar (120 km)",
        "radar_name": "Regional: Nan TMD Radar (120 km)",
        "radar_url": "https://weather.tmd.go.th/nan120Loop.php",
        "is_neighbor_radar": False,
        "lat": 18.8080, "lon": 100.7833,
    },
    {
        "icao": "VTCL", "name": "Lampang (LPT)", "region": "Northern Region",
        "rwy": 175, "rwy_ident": "18/36", "rwy_dimensions": "1,975m x 30m",
        "rwy_ends": [{"ident": "18", "heading": 175}, {"ident": "36", "heading": 355}],
        "runways": [{"ident": "18/36", "dimensions": "1,975m x 30m", "ends": [{"ident": "18", "heading": 175}, {"ident": "36", "heading": 355}]}],
        "radar": "Regional: Lamphun / Lampang TMD Radar",
        "radar_name": "Regional: Lamphun / Lampang TMD Radar",
        "radar_url": "https://weather.tmd.go.th/lmploop.php",
        "is_neighbor_radar": True,
        "lat": 18.2619, "lon": 99.5053,
    },
    {
        "icao": "VTPP", "name": "Phitsanulok (PHS)", "region": "Northern Region",
        "rwy": 144, "rwy_ident": "14/32", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "14", "heading": 144}, {"ident": "32", "heading": 324}],
        "runways": [{"ident": "14/32", "dimensions": "3,000m x 45m", "ends": [{"ident": "14", "heading": 144}, {"ident": "32", "heading": 324}]}],
        "radar": "On-field: Phitsanulok TMD Radar",
        "radar_name": "On-field: Phitsanulok TMD Radar",
        "radar_url": "https://weather.tmd.go.th/phsloop.php",
        "is_neighbor_radar": False,
        "lat": 16.7828, "lon": 100.2789,
    },
    # Northeastern Region
    {
        "icao": "VTUK", "name": "Khon Kaen (KKC)", "region": "Northeastern Region (Isan)",
        "rwy": 214, "rwy_ident": "03/21", "rwy_dimensions": "3,050m x 45m",
        "rwy_ends": [{"ident": "21", "heading": 214}, {"ident": "03", "heading": 34}],
        "runways": [{"ident": "03/21", "dimensions": "3,050m x 45m", "ends": [{"ident": "21", "heading": 214}, {"ident": "03", "heading": 34}]}],
        "radar": "On-field: Khon Kaen TMD Radar",
        "radar_name": "On-field: Khon Kaen TMD Radar",
        "radar_url": "https://weather.tmd.go.th/kkn240loop.php",
        "is_neighbor_radar": False,
        "lat": 16.4667, "lon": 102.7833,
    },
    {
        "icao": "VTUD", "name": "Udon Thani (UTH)", "region": "Northeastern Region (Isan)",
        "rwy": 118, "rwy_ident": "12/30", "rwy_dimensions": "3,048m x 45m",
        "rwy_ends": [{"ident": "12", "heading": 118}, {"ident": "30", "heading": 298}],
        "runways": [{"ident": "12/30", "dimensions": "3,048m x 45m", "ends": [{"ident": "12", "heading": 118}, {"ident": "30", "heading": 298}]}],
        "radar": "Regional: Sakon Nakhon TMD Radar (~85 km E)",
        "radar_name": "Regional: Sakon Nakhon TMD Radar (~85 km E)",
        "radar_url": "https://weather.tmd.go.th/sknloop.php",
        "is_neighbor_radar": True,
        "lat": 17.3867, "lon": 102.7883,
    },
    {
        "icao": "VTUU", "name": "Ubon Ratchathani (UBP)", "region": "Northeastern Region (Isan)",
        "rwy": 52, "rwy_ident": "05/23", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "05", "heading": 52}, {"ident": "23", "heading": 232}],
        "runways": [{"ident": "05/23", "dimensions": "3,000m x 45m", "ends": [{"ident": "05", "heading": 52}, {"ident": "23", "heading": 232}]}],
        "radar": "On-field: Ubon Ratchathani TMD Radar",
        "radar_name": "On-field: Ubon Ratchathani TMD Radar",
        "radar_url": "https://weather.tmd.go.th/ubn240loop.php",
        "is_neighbor_radar": False,
        "lat": 15.2514, "lon": 104.8703,
    },
    {
        "icao": "VTUV", "name": "Roi Et (ROI)", "region": "Northeastern Region (Isan)",
        "rwy": 183, "rwy_ident": "18/36", "rwy_dimensions": "2,100m x 45m",
        "rwy_ends": [{"ident": "18", "heading": 183}, {"ident": "36", "heading": 3}],
        "runways": [{"ident": "18/36", "dimensions": "2,100m x 45m", "ends": [{"ident": "18", "heading": 183}, {"ident": "36", "heading": 3}]}],
        "radar": "Regional: Khon Kaen TMD Radar (~115 km NW)",
        "radar_name": "Regional: Khon Kaen TMD Radar (~115 km NW)",
        "radar_url": "https://weather.tmd.go.th/kkn240loop.php",
        "is_neighbor_radar": True,
        "lat": 16.1168, "lon": 103.7738,
    },
    {
        "icao": "VTUO", "name": "Buriram (BFV)", "region": "Northeastern Region (Isan)",
        "rwy": 35, "rwy_ident": "04/22", "rwy_dimensions": "2,100m x 45m",
        "rwy_ends": [{"ident": "04", "heading": 35}, {"ident": "22", "heading": 215}],
        "runways": [{"ident": "04/22", "dimensions": "2,100m x 45m", "ends": [{"ident": "04", "heading": 35}, {"ident": "22", "heading": 215}]}],
        "radar": "Regional: Khon Kaen TMD Radar (~140 km N)",
        "radar_name": "Regional: Khon Kaen TMD Radar (~140 km N)",
        "radar_url": "https://weather.tmd.go.th/kkn240loop.php",
        "is_neighbor_radar": True,
        "lat": 15.2289, "lon": 103.2536,
    },
    {
        "icao": "VTUL", "name": "Loei (LOE)", "region": "Northeastern Region (Isan)",
        "rwy": 16, "rwy_ident": "01/19", "rwy_dimensions": "2,100m x 45m",
        "rwy_ends": [{"ident": "01", "heading": 16}, {"ident": "19", "heading": 196}],
        "runways": [{"ident": "01/19", "dimensions": "2,100m x 45m", "ends": [{"ident": "01", "heading": 16}, {"ident": "19", "heading": 196}]}],
        "radar": "Regional: Phitsanulok TMD Radar (~170 km W)",
        "radar_name": "Regional: Phitsanulok TMD Radar (~170 km W)",
        "radar_url": "https://weather.tmd.go.th/phsloop.php",
        "is_neighbor_radar": True,
        "lat": 17.4392, "lon": 101.7222,
    },
    {
        "icao": "VTUI", "name": "Sakon Nakhon (SNO)", "region": "Northeastern Region (Isan)",
        "rwy": 46, "rwy_ident": "05/23", "rwy_dimensions": "2,600m x 45m",
        "rwy_ends": [{"ident": "05", "heading": 46}, {"ident": "23", "heading": 226}],
        "runways": [{"ident": "05/23", "dimensions": "2,600m x 45m", "ends": [{"ident": "05", "heading": 46}, {"ident": "23", "heading": 226}]}],
        "radar": "On-field: Sakon Nakhon TMD Radar",
        "radar_name": "On-field: Sakon Nakhon TMD Radar",
        "radar_url": "https://weather.tmd.go.th/sknloop.php",
        "is_neighbor_radar": False,
        "lat": 17.1953, "lon": 104.1189,
    },
    {
        "icao": "VTUW", "name": "Nakhon Phanom (KOP)", "region": "Northeastern Region (Isan)",
        "rwy": 145, "rwy_ident": "15/33", "rwy_dimensions": "2,000m x 45m",
        "rwy_ends": [{"ident": "15", "heading": 145}, {"ident": "33", "heading": 325}],
        "runways": [{"ident": "15/33", "dimensions": "2,000m x 45m", "ends": [{"ident": "15", "heading": 145}, {"ident": "33", "heading": 325}]}],
        "radar": "Regional: Sakon Nakhon TMD Radar (~60 km W)",
        "radar_name": "Regional: Sakon Nakhon TMD Radar (~60 km W)",
        "radar_url": "https://weather.tmd.go.th/sknloop.php",
        "is_neighbor_radar": True,
        "lat": 17.3839, "lon": 104.6419,
    },
    # Southern Region
    {
        "icao": "VTPH", "name": "Hua Hin (HHQ)", "region": "Southern Region",
        "rwy": 160, "rwy_ident": "16/34", "rwy_dimensions": "2,100m x 45m",
        "rwy_ends": [{"ident": "16", "heading": 160}, {"ident": "34", "heading": 340}],
        "runways": [{"ident": "16/34", "dimensions": "2,100m x 45m", "ends": [{"ident": "16", "heading": 160}, {"ident": "34", "heading": 340}]}],
        "radar": "Local: Hua Hin TMD Radar",
        "radar_name": "Local: Hua Hin TMD Radar",
        "radar_url": "https://weather.tmd.go.th/hhnLoop.php",
        "is_neighbor_radar": False,
        "lat": 12.6361, "lon": 99.9517,
    },
    {
        "icao": "VTSP", "name": "Phuket (HKT)", "region": "Southern Region",
        "rwy": 265, "rwy_ident": "09/27", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "27", "heading": 265}, {"ident": "09", "heading": 85}],
        "runways": [{"ident": "09/27", "dimensions": "3,000m x 45m", "ends": [{"ident": "27", "heading": 265}, {"ident": "09", "heading": 85}]}],
        "radar": "On-field: Phuket TMD Radar",
        "radar_name": "On-field: Phuket TMD Radar",
        "radar_url": "https://weather.tmd.go.th/pktloop.php",
        "is_neighbor_radar": False,
        "lat": 8.1132, "lon": 98.3169,
    },
    {
        "icao": "VTSG", "name": "Krabi (KBV)", "region": "Southern Region",
        "rwy": 321, "rwy_ident": "14/32", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "32", "heading": 321}, {"ident": "14", "heading": 141}],
        "runways": [{"ident": "14/32", "dimensions": "3,000m x 45m", "ends": [{"ident": "32", "heading": 321}, {"ident": "14", "heading": 141}]}],
        "radar": "Local/Regional: Krabi / Phuket TMD Radar",
        "radar_name": "Local/Regional: Krabi / Phuket TMD Radar",
        "radar_url": "https://weather.tmd.go.th/krbLoop.php",
        "is_neighbor_radar": True,
        "lat": 8.0994, "lon": 98.9858,
    },
    {
        "icao": "VTSS", "name": "Hat Yai (HDY)", "region": "Southern Region",
        "rwy": 262, "rwy_ident": "08/26", "rwy_dimensions": "3,050m x 45m",
        "rwy_ends": [{"ident": "26", "heading": 262}, {"ident": "08", "heading": 82}],
        "runways": [{"ident": "08/26", "dimensions": "3,050m x 45m", "ends": [{"ident": "26", "heading": 262}, {"ident": "08", "heading": 82}]}],
        "radar": "On-field: Hat Yai TMD Radar",
        "radar_name": "On-field: Hat Yai TMD Radar",
        "radar_url": "https://weather.tmd.go.th/hyiloop.php",
        "is_neighbor_radar": False,
        "lat": 6.9331, "lon": 100.3931,
    },
    {
        "icao": "VTSB", "name": "Surat Thani (URT)", "region": "Southern Region",
        "rwy": 224, "rwy_ident": "04/22", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "22", "heading": 224}, {"ident": "04", "heading": 44}],
        "runways": [{"ident": "04/22", "dimensions": "3,000m x 45m", "ends": [{"ident": "22", "heading": 224}, {"ident": "04", "heading": 44}]}],
        "radar": "Local: Surat Thani TMD Radar",
        "radar_name": "Local: Surat Thani TMD Radar",
        "radar_url": "https://weather.tmd.go.th/srtloop.php",
        "is_neighbor_radar": False,
        "lat": 9.1328, "lon": 99.1356,
    },
    {
        "icao": "VTSM", "name": "Koh Samui (USM)", "region": "Southern Region",
        "rwy": 174, "rwy_ident": "17/35", "rwy_dimensions": "2,100m x 45m",
        "rwy_ends": [{"ident": "17", "heading": 174}, {"ident": "35", "heading": 354}],
        "runways": [{"ident": "17/35", "dimensions": "2,100m x 45m", "ends": [{"ident": "17", "heading": 174}, {"ident": "35", "heading": 354}]}],
        "radar": "Regional: Surat Thani TMD Radar (~110 km SW)",
        "radar_name": "Regional: Surat Thani TMD Radar (~110 km SW)",
        "radar_url": "https://weather.tmd.go.th/srtloop.php",
        "is_neighbor_radar": True,
        "lat": 9.5478, "lon": 100.0622,
    },
    {
        "icao": "VTST", "name": "Trang (TST)", "region": "Southern Region",
        "rwy": 261, "rwy_ident": "08/26", "rwy_dimensions": "2,320m x 45m",
        "rwy_ends": [{"ident": "26", "heading": 261}, {"ident": "08", "heading": 81}],
        "runways": [{"ident": "08/26", "dimensions": "2,320m x 45m", "ends": [{"ident": "26", "heading": 261}, {"ident": "08", "heading": 81}]}],
        "radar": "Local: Trang TMD Radar",
        "radar_name": "Local: Trang TMD Radar",
        "radar_url": "https://weather.tmd.go.th/trgloop.php",
        "is_neighbor_radar": False,
        "lat": 7.5089, "lon": 99.6161,
    },
    {
        "icao": "VTSF", "name": "Nakhon Si Thammarat (NST)", "region": "Southern Region",
        "rwy": 6, "rwy_ident": "01/19", "rwy_dimensions": "2,100m x 45m",
        "rwy_ends": [{"ident": "01", "heading": 6}, {"ident": "19", "heading": 186}],
        "runways": [{"ident": "01/19", "dimensions": "2,100m x 45m", "ends": [{"ident": "01", "heading": 6}, {"ident": "19", "heading": 186}]}],
        "radar": "Regional: Songkhla Satingpra / Surat Thani TMD Radar (~110-130 km)",
        "radar_name": "Regional: Songkhla Satingpra / Surat Thani TMD Radar (~110-130 km)",
        "radar_url": "https://weather.tmd.go.th/stploop.php",
        "is_neighbor_radar": True,
        "lat": 8.5406, "lon": 99.9439,
    },
    {
        "icao": "VTSR", "name": "Ranong (UNN)", "region": "Southern Region",
        "rwy": 204, "rwy_ident": "02/20", "rwy_dimensions": "2,000m x 45m",
        "rwy_ends": [{"ident": "20", "heading": 204}, {"ident": "02", "heading": 24}],
        "runways": [{"ident": "02/20", "dimensions": "2,000m x 45m", "ends": [{"ident": "20", "heading": 204}, {"ident": "02", "heading": 24}]}],
        "radar": "Local: Ranong TMD Radar",
        "radar_name": "Local: Ranong TMD Radar",
        "radar_url": "https://weather.tmd.go.th/rng240Loop.php",
        "is_neighbor_radar": False,
        "lat": 9.7778, "lon": 98.5856,
    },
    {
        "icao": "VTSE", "name": "Chumphon (CJM)", "region": "Southern Region",
        "rwy": 240, "rwy_ident": "06/24", "rwy_dimensions": "2,100m x 45m",
        "rwy_ends": [{"ident": "24", "heading": 240}, {"ident": "06", "heading": 60}],
        "runways": [{"ident": "06/24", "dimensions": "2,100m x 45m", "ends": [{"ident": "24", "heading": 240}, {"ident": "06", "heading": 60}]}],
        "radar": "Local: Chumphon TMD Radar",
        "radar_name": "Local: Chumphon TMD Radar",
        "radar_url": "https://weather.tmd.go.th/cmploop.php",
        "is_neighbor_radar": False,
        "lat": 10.7117, "lon": 99.3619,
    },
    {
        "icao": "VTSC", "name": "Narathiwat (NAW)", "region": "Southern Region",
        "rwy": 203, "rwy_ident": "02/20", "rwy_dimensions": "2,500m x 45m",
        "rwy_ends": [{"ident": "20", "heading": 203}, {"ident": "02", "heading": 23}],
        "runways": [{"ident": "02/20", "dimensions": "2,500m x 45m", "ends": [{"ident": "20", "heading": 203}, {"ident": "02", "heading": 23}]}],
        "radar": "Local: Narathiwat TMD Radar",
        "radar_name": "Local: Narathiwat TMD Radar",
        "radar_url": "https://weather.tmd.go.th/nrtloop.php",
        "is_neighbor_radar": False,
        "lat": 6.5197, "lon": 101.7431,
    },
]

AIRPORTS_ALIASES = {
    "VTSK": "VTSF",
    "VTSN": "VTSC"
}

INTERNATIONAL_AIRPORTS_CONFIG = [
    # CLMV (Cambodia / Laos / Myanmar / Vietnam)
    {
        "icao": "VYYY", "name": "Yangon (RGN)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 214, "rwy_ident": "03/21", "rwy_dimensions": "3,414m x 61m",
        "rwy_ends": [{"ident": "21", "heading": 214}, {"ident": "03", "heading": 34}],
        "runways": [{"ident": "03/21", "dimensions": "3,414m x 61m", "ends": [{"ident": "21", "heading": 214}, {"ident": "03", "heading": 34}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,16.9073,96.1332,8",
        "is_neighbor_radar": False,
        "lat": 16.9073, "lon": 96.1332,
    },
    {
        "icao": "VVNB", "name": "Hanoi Noi Bai (HAN)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 109, "rwy_ident": "11L/29R & 11R/29L", "rwy_dimensions": "3,200m / 3,800m x 45m",
        "rwy_ends": [{"ident": "11L", "heading": 109}, {"ident": "29R", "heading": 289}],
        "runways": [
            {"ident": "11L/29R", "dimensions": "3,200m x 45m", "ends": [{"ident": "11L", "heading": 109}, {"ident": "29R", "heading": 289}]},
            {"ident": "11R/29L", "dimensions": "3,800m x 45m", "ends": [{"ident": "11R", "heading": 109}, {"ident": "29L", "heading": 289}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,21.2212,105.8072,8",
        "is_neighbor_radar": False,
        "lat": 21.2212, "lon": 105.8072,
    },
    {
        "icao": "VVDN", "name": "Da Nang (DAD)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 172, "rwy_ident": "17L/35R & 17R/35L", "rwy_dimensions": "3,048m / 3,500m x 45m",
        "rwy_ends": [{"ident": "17L", "heading": 172}, {"ident": "35R", "heading": 352}],
        "runways": [
            {"ident": "17L/35R", "dimensions": "3,048m x 45m", "ends": [{"ident": "17L", "heading": 172}, {"ident": "35R", "heading": 352}]},
            {"ident": "17R/35L", "dimensions": "3,500m x 45m", "ends": [{"ident": "17R", "heading": 172}, {"ident": "35L", "heading": 352}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,16.0439,108.1994,8",
        "is_neighbor_radar": False,
        "lat": 16.0439, "lon": 108.1994,
    },
    {
        "icao": "VDSA", "name": "Siem Reap-Angkor (SAI)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 54, "rwy_ident": "05/23", "rwy_dimensions": "3,600m x 45m",
        "rwy_ends": [{"ident": "05", "heading": 54}, {"ident": "23", "heading": 234}],
        "runways": [{"ident": "05/23", "dimensions": "3,600m x 45m", "ends": [{"ident": "05", "heading": 54}, {"ident": "23", "heading": 234}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,13.3622,104.2231,8",
        "is_neighbor_radar": False,
        "lat": 13.3622, "lon": 104.2231,
    },
    {
        "icao": "VLVT", "name": "Vientiane Wattay (VTE)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 130, "rwy_ident": "13/31", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "13", "heading": 130}, {"ident": "31", "heading": 310}],
        "runways": [{"ident": "13/31", "dimensions": "3,000m x 45m", "ends": [{"ident": "13", "heading": 130}, {"ident": "31", "heading": 310}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,17.9883,102.5633,8",
        "is_neighbor_radar": False,
        "lat": 17.9883, "lon": 102.5633,
    },
    {
        "icao": "VVPQ", "name": "Phu Quoc (PQC)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 100, "rwy_ident": "10/28", "rwy_dimensions": "3,000m x 45m",
        "rwy_ends": [{"ident": "10", "heading": 100}, {"ident": "28", "heading": 280}],
        "runways": [{"ident": "10/28", "dimensions": "3,000m x 45m", "ends": [{"ident": "10", "heading": 100}, {"ident": "28", "heading": 280}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,10.1698,103.9931,8",
        "is_neighbor_radar": False,
        "lat": 10.1698, "lon": 103.9931,
    },
    {
        "icao": "VVTS", "name": "Ho Chi Minh Tan Son Nhat (SGN)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 69, "rwy_ident": "07L/25R & 07R/25L", "rwy_dimensions": "3,048m / 3,800m x 45m",
        "rwy_ends": [{"ident": "07L", "heading": 69}, {"ident": "25R", "heading": 249}],
        "runways": [
            {"ident": "07L/25R", "dimensions": "3,048m x 45m", "ends": [{"ident": "07L", "heading": 69}, {"ident": "25R", "heading": 249}]},
            {"ident": "07R/25L", "dimensions": "3,800m x 45m", "ends": [{"ident": "07R", "heading": 69}, {"ident": "25L", "heading": 249}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,10.8188,106.6519,8",
        "is_neighbor_radar": False,
        "lat": 10.8188, "lon": 106.6519,
    },
    {
        "icao": "VVCR", "name": "Cam Ranh / Nha Trang (CXR)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 20, "rwy_ident": "02L/20R & 02R/20L", "rwy_dimensions": "3,048m x 45m",
        "rwy_ends": [{"ident": "02L", "heading": 20}, {"ident": "20R", "heading": 200}],
        "runways": [
            {"ident": "02L/20R", "dimensions": "3,048m x 45m", "ends": [{"ident": "02L", "heading": 20}, {"ident": "20R", "heading": 200}]},
            {"ident": "02R/20L", "dimensions": "3,048m x 45m", "ends": [{"ident": "02R", "heading": 20}, {"ident": "20L", "heading": 200}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,11.9982,109.2194,8",
        "is_neighbor_radar": False,
        "lat": 11.9982, "lon": 109.2194,
    },
    {
        "icao": "VDTI", "name": "Phnom Penh Techo (KTI)", "region": "CLMV (Cambodia / Laos / Myanmar / Vietnam)",
        "rwy": 51, "rwy_ident": "05/23", "rwy_dimensions": "4,000m x 60m",
        "rwy_ends": [{"ident": "05", "heading": 51}, {"ident": "23", "heading": 231}],
        "runways": [{"ident": "05/23", "dimensions": "4,000m x 60m", "ends": [{"ident": "05", "heading": 51}, {"ident": "23", "heading": 231}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,11.3542,104.9222,8",
        "is_neighbor_radar": False,
        "lat": 11.3542, "lon": 104.9222,
    },
    # Malaysia & Singapore
    {
        "icao": "WMKK", "name": "Kuala Lumpur (KUL)", "region": "Malaysia & Singapore",
        "rwy": 146, "rwy_ident": "14L/32R, 14R/32L & 15/33", "rwy_dimensions": "4,056m x 60m",
        "rwy_ends": [{"ident": "14L", "heading": 146}, {"ident": "32R", "heading": 326}],
        "runways": [
            {"ident": "14L/32R", "dimensions": "4,056m x 60m", "ends": [{"ident": "14L", "heading": 146}, {"ident": "32R", "heading": 326}]},
            {"ident": "14R/32L", "dimensions": "4,056m x 60m", "ends": [{"ident": "14R", "heading": 146}, {"ident": "32L", "heading": 326}]},
            {"ident": "15/33", "dimensions": "3,960m x 60m", "ends": [{"ident": "15", "heading": 146}, {"ident": "33", "heading": 326}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,2.7456,101.7099,8",
        "is_neighbor_radar": False,
        "lat": 2.7456, "lon": 101.7099,
    },
    {
        "icao": "WMKP", "name": "Penang (PEN)", "region": "Malaysia & Singapore",
        "rwy": 41, "rwy_ident": "04/22", "rwy_dimensions": "3,352m x 45m",
        "rwy_ends": [{"ident": "04", "heading": 41}, {"ident": "22", "heading": 221}],
        "runways": [{"ident": "04/22", "dimensions": "3,352m x 45m", "ends": [{"ident": "04", "heading": 41}, {"ident": "22", "heading": 221}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,5.2971,100.2769,8",
        "is_neighbor_radar": False,
        "lat": 5.2971, "lon": 100.2769,
    },
    {
        "icao": "WSSS", "name": "Singapore Changi (SIN)", "region": "Malaysia & Singapore",
        "rwy": 23, "rwy_ident": "02L/20R, 02C/20C & 02R/20L", "rwy_dimensions": "4,000m x 60m",
        "rwy_ends": [{"ident": "02L", "heading": 23}, {"ident": "20R", "heading": 203}],
        "runways": [
            {"ident": "02L/20R", "dimensions": "4,000m x 60m", "ends": [{"ident": "02L", "heading": 23}, {"ident": "20R", "heading": 203}]},
            {"ident": "02C/20C", "dimensions": "4,000m x 60m", "ends": [{"ident": "02C", "heading": 23}, {"ident": "20C", "heading": 203}]},
            {"ident": "02R/20L", "dimensions": "4,000m x 60m", "ends": [{"ident": "02R", "heading": 23}, {"ident": "20L", "heading": 203}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,1.3502,103.9940,8",
        "is_neighbor_radar": False,
        "lat": 1.3502, "lon": 103.9940,
    },
    {
        "icao": "WMKJ", "name": "Johor Bahru Senai (JHB)", "region": "Malaysia & Singapore",
        "rwy": 161, "rwy_ident": "16/34", "rwy_dimensions": "3,800m x 45m",
        "rwy_ends": [{"ident": "16", "heading": 161}, {"ident": "34", "heading": 341}],
        "runways": [{"ident": "16/34", "dimensions": "3,800m x 45m", "ends": [{"ident": "16", "heading": 161}, {"ident": "34", "heading": 341}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,1.6413,103.6696,8",
        "is_neighbor_radar": False,
        "lat": 1.6413, "lon": 103.6696,
    },
    # Greater China & Macau
    {
        "icao": "ZGHA", "name": "Changsha Huanghua (CSX)", "region": "Greater China & Macau",
        "rwy": 181, "rwy_ident": "18L/36R & 18R/36L", "rwy_dimensions": "3,200m x 45m / 3,800m x 60m",
        "rwy_ends": [{"ident": "18L", "heading": 181}, {"ident": "36R", "heading": 1}],
        "runways": [
            {"ident": "18L/36R", "dimensions": "3,200m x 45m", "ends": [{"ident": "18L", "heading": 181}, {"ident": "36R", "heading": 1}]},
            {"ident": "18R/36L", "dimensions": "3,800m x 60m", "ends": [{"ident": "18R", "heading": 181}, {"ident": "36L", "heading": 1}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,28.1892,113.2200,8",
        "is_neighbor_radar": False,
        "lat": 28.1892, "lon": 113.2200,
    },
    {
        "icao": "ZUCK", "name": "Chongqing Jiangbei (CKG)", "region": "Greater China & Macau",
        "rwy": 22, "rwy_ident": "02L/20R, 02R/20L & 03/21", "rwy_dimensions": "3,200m-3,800m",
        "rwy_ends": [{"ident": "02L", "heading": 22}, {"ident": "20R", "heading": 202}],
        "runways": [
            {"ident": "02L/20R", "dimensions": "3,200m x 45m", "ends": [{"ident": "02L", "heading": 22}, {"ident": "20R", "heading": 202}]},
            {"ident": "02R/20L", "dimensions": "3,600m x 45m", "ends": [{"ident": "02R", "heading": 22}, {"ident": "20L", "heading": 202}]},
            {"ident": "03/21", "dimensions": "3,800m x 60m", "ends": [{"ident": "03", "heading": 22}, {"ident": "21", "heading": 202}]},
        ],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,29.7192,106.6417,8",
        "is_neighbor_radar": False,
        "lat": 29.7192, "lon": 106.6417,
    },
    {
        "icao": "VMMC", "name": "Macau (MFM)", "region": "Greater China & Macau",
        "rwy": 164, "rwy_ident": "16/34", "rwy_dimensions": "3,360m x 45m",
        "rwy_ends": [{"ident": "16", "heading": 164}, {"ident": "34", "heading": 344}],
        "runways": [{"ident": "16/34", "dimensions": "3,360m x 45m", "ends": [{"ident": "16", "heading": 164}, {"ident": "34", "heading": 344}]}],
        "radar": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_name": "Global Radar: Windy.com Live Satellite/Radar",
        "radar_url": "https://www.windy.com/?radar,22.1496,113.5915,8",
        "is_neighbor_radar": False,
        "lat": 22.1496, "lon": 113.5915,
    },
]

INTERNATIONAL_ALIASES = {
    "MWKP": "WMKP",
    "VDPP": "VDTI",
    "VDSI": "VDTI",
    "VDSR": "VDSA",
}

ALL_ALIASES = {**AIRPORTS_ALIASES, **INTERNATIONAL_ALIASES}

INTERNATIONAL_BY_ICAO = {a["icao"]: a for a in INTERNATIONAL_AIRPORTS_CONFIG}
for alias, target in INTERNATIONAL_ALIASES.items():
    if target in INTERNATIONAL_BY_ICAO:
        INTERNATIONAL_BY_ICAO[alias] = INTERNATIONAL_BY_ICAO[target]

AIRPORTS_BY_ICAO = {a["icao"]: a for a in AIRPORTS_CONFIG}
for a in INTERNATIONAL_AIRPORTS_CONFIG:
    AIRPORTS_BY_ICAO[a["icao"]] = a
# Also support aliases in lookup
for alias, target in ALL_ALIASES.items():
    if target in AIRPORTS_BY_ICAO:
        AIRPORTS_BY_ICAO[alias] = AIRPORTS_BY_ICAO[target]


def is_international_icao(icao: str) -> bool:
    code = (icao or "").strip().upper()
    canonical = INTERNATIONAL_ALIASES.get(code, code)
    return canonical in INTERNATIONAL_BY_ICAO

RAIN_REGEX = re.compile(r'\b(-|\+)?(TS|SH|FZ|BL)?(RA|DZ|GR|GS|SG|PL|UP|SN)\b|\b(-|\+)?TS\b|\bSQ\b', re.IGNORECASE)

def _ensure_utc(dt: Optional[datetime] = None) -> datetime:
    if dt is None:
        return datetime.now(timezone.utc)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)

def _parse_iso_utc(ts: Optional[str]) -> Optional[datetime]:
    if not ts or not isinstance(ts, str):
        return None
    try:
        dt = datetime.fromisoformat(ts.strip().replace("Z", "+00:00"))
        return _ensure_utc(dt)
    except Exception:
        return None

def _is_nil_report(raw_text: Optional[str]) -> bool:
    if not raw_text or not isinstance(raw_text, str):
        return True
    cleaned = raw_text.strip()
    if not cleaned:
        return True
    return bool(re.search(r'\bNIL\b', cleaned.upper()))

def _resolve_zulu_datetime(text_or_zulu: Optional[str], ref_utc: Optional[datetime] = None) -> Optional[datetime]:
    """Resolves a DDHHMMZ observation/issue group to a UTC datetime using ref_utc for month/year."""
    if not text_or_zulu or not isinstance(text_or_zulu, str):
        return None
    match = re.search(r'\b(\d{2})(\d{2})(\d{2})Z\b', text_or_zulu.upper())
    if not match:
        return None
    day = int(match.group(1))
    hour = int(match.group(2))
    minute = int(match.group(3))
    if not (1 <= day <= 31 and 0 <= hour <= 23 and 0 <= minute <= 59):
        return None

    ref = _ensure_utc(ref_utc)
    month_candidates = [
        (ref.year - 1, 12) if ref.month == 1 else (ref.year, ref.month - 1),
        (ref.year, ref.month),
        (ref.year + 1, 1) if ref.month == 12 else (ref.year, ref.month + 1),
    ]
    best_dt = None
    best_score = None
    for yr, mo in month_candidates:
        try:
            cand = datetime(yr, mo, day, hour, minute, tzinfo=timezone.utc)
        except ValueError:
            continue
        delta = (cand - ref).total_seconds()
        # Slightly penalize timestamps more than 6 hours in the future (month rollover guard)
        penalty = 0 if delta <= 21600 else 1
        score = (penalty, abs(delta))
        if best_score is None or score < best_score:
            best_score = score
            best_dt = cand
    return best_dt

def _get_fallback_db_path() -> str:
    return os.path.join(_FALLBACK_DIR, os.path.basename(DB_FILE) or "aerocast_db.json")

def _get_fallback_intl_db_path() -> str:
    return os.path.join(_FALLBACK_DIR, os.path.basename(INTL_DB_FILE) or "aerocast_intl_db.json")

def _get_fallback_csv_path() -> str:
    return os.path.join(_FALLBACK_DIR, os.path.basename(ARCHIVE_CSV_FILE) or "observations_archive.csv")

def _atomic_write_json(target_path: str, data: Dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(target_path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".aerocast_", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        os.replace(tmp_path, target_path)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass
        raise

def _is_fresh_enough(obs_dt: Optional[datetime], fetched_dt: Optional[datetime], now_utc: datetime, max_age_hours: Optional[int]) -> bool:
    effective_dt = obs_dt or fetched_dt
    if effective_dt is None:
        return False
    if effective_dt > now_utc + timedelta(hours=6):
        return False
    if max_age_hours is None:
        return True
    return (now_utc - effective_dt).total_seconds() <= max_age_hours * 3600

def _parse_temp_token(token: str) -> Optional[int]:
    if not token or "/" in token:
        return None
    try:
        if token.startswith("M"):
            return -int(token[1:])
        return int(token)
    except ValueError:
        return None

def is_operational_window(now_utc: datetime) -> bool:
    """Returns True if current UTC time is within operational window: 2210Z to 1210Z."""
    now_utc = _ensure_utc(now_utc)
    h = now_utc.hour
    m = now_utc.minute
    if h >= 22:
        return not (h == 22 and m < 10)
    elif h < 12:
        return True
    elif h == 12:
        return m <= 10
    else:
        return False

def get_cadence_status(now_utc: datetime) -> Dict[str, Any]:
    """Computes operational cadence status, next slot (:10Z or :40Z), and countdown."""
    now_utc = _ensure_utc(now_utc)
    is_active = is_operational_window(now_utc)
    h = now_utc.hour
    m = now_utc.minute

    if is_active:
        if h == 12 and m >= 10:
            # 1210Z is the final slot of the daylight ops window; next slot is 2210Z today
            target_hour = 22
            target_min = 10
            next_day_offset = 0
        elif m < 10:
            target_min = 10
            target_hour = h
            next_day_offset = 0
        elif 10 <= m < 40:
            target_min = 40
            target_hour = h
            next_day_offset = 0
        else:
            target_min = 10
            target_hour = (h + 1) % 24
            next_day_offset = 1 if h == 23 else 0

        target_time = now_utc.replace(hour=target_hour, minute=target_min, second=0, microsecond=0) + timedelta(days=next_day_offset)
        secs_remaining = max(0, int((target_time - now_utc).total_seconds()))
    else:
        # Currently in night hold / standby (between 1211Z and 2209Z)
        target_time = now_utc.replace(hour=22, minute=10, second=0, microsecond=0)
        if target_time < now_utc:
            target_time += timedelta(days=1)
        secs_remaining = max(0, int((target_time - now_utc).total_seconds()))
        target_hour = 22
        target_min = 10

    mins_rem = secs_remaining // 60
    secs_rem = secs_remaining % 60

    return {
        "is_active_window": is_active,
        "window_name": "DAYLIGHT OPS (2210Z - 1210Z)" if is_active else "STANDBY / NIGHT HOLD",
        "slots_minute": [10, 40],
        "next_slot_zulu": f"{target_hour:02d}{target_min:02d}Z",
        "seconds_remaining": secs_remaining,
        "countdown_text": f"{mins_rem}m {secs_rem:02d}s" if mins_rem < 60 else f"{mins_rem // 60}h {mins_rem % 60}m"
    }

def parse_metar(raw_text: str, now_utc: Optional[datetime] = None) -> Dict[str, Any]:
    """
    Parses observed wind, gusts, variability sector, visibility (int), weather, clouds,
    temp, dewpoint, QNH, and optional TREND from a raw METAR/SPECI.
    Strips RMK and TREND (NOSIG/BECMG/TEMPO) before extracting observed present weather and vis.
    """
    raw_clean = (raw_text or "").strip()
    no_rmk = re.split(r'\bRMK\b', raw_clean, maxsplit=1, flags=re.IGNORECASE)[0].strip()
    trend_match = re.search(r'\b(NOSIG|BECMG|TEMPO)\b', no_rmk, re.IGNORECASE)
    if trend_match:
        body = no_rmk[:trend_match.start()].strip()
        trend_str = no_rmk[trend_match.start():].strip()
    else:
        body = no_rmk
        trend_str = ""
    tokens = body.split()

    time_match = re.search(r'\b\d{2}(\d{4})Z\b', body)
    zulu_time = time_match.group(0) if time_match else "0000Z"
    obs_dt = _resolve_zulu_datetime(body, now_utc) if not _is_nil_report(raw_clean) else None

    wind_dir: Any = "CALM"
    wind_dir_str = "000"
    wind_spd = 0
    wind_gust = 0
    wind_var_from: Optional[int] = None
    wind_var_to: Optional[int] = None

    wind_match = re.search(r'\b(VRB|\d{3})(\d{2,3})(?:G(\d{2,3}))?KT\b', body)
    if wind_match:
        dir_str = wind_match.group(1).upper()
        wind_spd = int(wind_match.group(2))
        if wind_match.group(3):
            wind_gust = int(wind_match.group(3))
        if dir_str == "VRB":
            wind_dir = "VRB"
            wind_dir_str = "VRB"
        elif wind_spd == 0:
            wind_dir = "CALM"
            wind_dir_str = dir_str
        else:
            wind_dir = int(dir_str)
            wind_dir_str = dir_str

    var_match = re.search(r'\b(\d{3})V(\d{3})\b', body)
    if var_match:
        wind_var_from = int(var_match.group(1))
        wind_var_to = int(var_match.group(2))

    vis_m = 9999
    vis_tokens = body[wind_match.end():].split() if wind_match else tokens
    found_vis = False
    for scan_tokens in (vis_tokens, tokens):
        if found_vis:
            break
        for t in scan_tokens:
            tu = t.upper()
            if tu == "CAVOK":
                vis_m = 9999
                found_vis = True
                break
            if re.match(r'^\d{4}$', tu):
                vis_m = int(tu)
                found_vis = True
                break
            sm_m = taf_decoder.VIS_SM_REGEX.match(tu)
            if sm_m:
                whole = int(sm_m.group(2)) if sm_m.group(2) else 0
                num = int(sm_m.group(3)) if sm_m.group(3) else 0
                den = int(sm_m.group(4)) if sm_m.group(4) else 1
                sm_val = float(whole) + (float(num) / float(den) if sm_m.group(3) else 0.0)
                vis_m = int(round(sm_val * 1609.34))
                found_vis = True
                break

    temp_c = None
    dewpoint_c = None
    temp_match = re.search(r'\b(M?\d{2})/(M?\d{2}|//)\b', body)
    if temp_match:
        temp_c = _parse_temp_token(temp_match.group(1))
        dewpoint_c = _parse_temp_token(temp_match.group(2))

    qnh_hpa = None
    qnh_match = re.search(r'\bQ(\d{4})\b', body)
    if qnh_match:
        qnh_hpa = int(qnh_match.group(1))
    else:
        alt_match = re.search(r'\bA(\d{4})\b', body)
        if alt_match:
            qnh_hpa = round(int(alt_match.group(1)) / 100.0 * 33.863886)

    has_rain = False
    has_ts = False
    has_mist_fog = False
    has_cb = False
    rain_phenomena: List[str] = []
    mist_phenomena: List[str] = []
    vicinity_phenomena: List[str] = []
    weather_tokens: List[str] = []
    clouds: List[str] = []

    for t in tokens:
        tu = t.upper()
        if tu == "CAVOK":
            clouds.append(tu)
            continue
        if taf_decoder.CLOUD_REGEX.match(tu):
            clouds.append(tu)
            if tu.endswith("CB") or tu.endswith("TCU"):
                has_cb = True
            continue
        # Skip recent weather tokens like RERA, RETSRA, RESHRA
        if tu.startswith("RE") and len(tu) >= 4:
            continue
        w = taf_decoder.parse_weather_token(tu)
        if w and w.raw != "NSW":
            weather_tokens.append(t)
            if w.is_ts:
                has_ts = True
            if w.intensity == "VC":
                vicinity_phenomena.append(t)
            if w.is_rain:
                has_rain = True
                rain_phenomena.append(t)
            if w.obscuration:
                has_mist_fog = True
                mist_phenomena.append(t)

    has_reduced_vis = (vis_m < 5000)
    reduced_vis_cause = None
    if has_reduced_vis:
        causes = []
        if has_rain:
            causes.append(f"Precipitation ({', '.join(rain_phenomena)})")
        if any("FG" in p.upper() for p in mist_phenomena):
            causes.append("Fog (FG)")
        elif any("BR" in p.upper() for p in mist_phenomena):
            causes.append("Mist (BR)")
        elif any("HZ" in p.upper() for p in mist_phenomena):
            causes.append("Haze (HZ)")
        elif mist_phenomena:
            causes.append(f"Obscuration ({', '.join(mist_phenomena)})")
        reduced_vis_cause = " & ".join(causes) if causes else "Reduced Visibility"

    return {
        "raw_text": raw_clean,
        "timestamp_zulu": zulu_time,
        "observation_utc": obs_dt.isoformat() if obs_dt else None,
        "trend_str": trend_str,
        "wind_dir": wind_dir,
        "wind_dir_str": wind_dir_str,
        "wind_speed_kt": wind_spd,
        "wind_gust_kt": wind_gust,
        "wind_var_from": wind_var_from,
        "wind_var_to": wind_var_to,
        "visibility_m": int(vis_m),
        "temp_c": temp_c,
        "dewpoint_c": dewpoint_c,
        "qnh_hpa": qnh_hpa,
        "clouds": clouds,
        "weather_tokens": weather_tokens,
        "has_rain": has_rain,
        "has_ts": has_ts,
        "rain_phenomena": rain_phenomena,
        "vicinity_phenomena": vicinity_phenomena,
        "has_mist_fog": has_mist_fog,
        "mist_phenomena": mist_phenomena,
        "has_reduced_vis": has_reduced_vis,
        "reduced_vis_cause": reduced_vis_cause,
        "has_cb": has_cb,
    }


def _max_crosswind_in_sector(
    speed_kt: float,
    rwy_heading: int,
    var_from: Optional[int],
    var_to: Optional[int],
) -> Optional[float]:
    """Analytical worst-case crosswind magnitude across a METAR dddVddd variability sector."""
    if speed_kt <= 0 or var_from is None or var_to is None:
        return None
    span = (var_to - var_from) % 360
    if span == 0:
        span = 360
    candidates = [var_from, var_to]
    for offset in (90, 270):
        crit = (rwy_heading + offset) % 360
        if (crit - var_from) % 360 <= span:
            candidates.append(crit)
    max_xw = 0.0
    for deg in candidates:
        xw = abs(speed_kt * math.sin(math.radians((deg - rwy_heading) % 360)))
        if xw > max_xw:
            max_xw = xw
    return round(max_xw, 1)


def _parallel_runway_idents(apt_conf: Dict[str, Any], active_heading: int, fallback_ident: str) -> List[str]:
    runways = apt_conf.get("runways") or []
    matches: List[str] = []
    for rwy in runways:
        for end in rwy.get("ends", []):
            diff = abs((end["heading"] - active_heading + 180) % 360 - 180)
            if diff <= 15:
                matches.append(end["ident"])
    return matches or [fallback_ident]


def compute_tactical_vector(
    icao: str,
    metar_data: Dict[str, Any],
    sounding: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Generates honest runway wind vector & METAR condition state without fabricated radar cells."""
    upper_icao = (icao or "").upper()
    canonical_icao = ALL_ALIASES.get(upper_icao, upper_icao)
    apt_conf = AIRPORTS_BY_ICAO.get(
        canonical_icao,
        {"rwy": 210, "name": icao, "rwy_ident": "21/03", "rwy_ends": [{"ident": "21", "heading": 210}]},
    )

    w_dir_raw = metar_data.get("wind_dir", 0)
    w_dir_str = metar_data.get("wind_dir_str", "")
    w_spd = int(metar_data.get("wind_speed_kt", 0) or 0)
    w_gust = int(metar_data.get("wind_gust_kt", 0) or 0)
    var_from = metar_data.get("wind_var_from")
    var_to = metar_data.get("wind_var_to")
    is_vrb = (w_dir_str == "VRB" or w_dir_raw == "VRB")
    is_calm = (not is_vrb) and (w_spd == 0 or w_dir_raw == "CALM")

    rwy_ends = apt_conf.get("rwy_ends", [{"ident": str(round(apt_conf["rwy"] / 10)), "heading": apt_conf["rwy"]}])

    best_end = rwy_ends[0]
    best_headwind = 0.0
    best_crosswind = 0.0
    gust_headwind: Optional[float] = None
    gust_crosswind: Optional[float] = None
    max_crosswind: Optional[float] = None
    max_gust_crosswind: Optional[float] = None

    if is_calm:
        best_end = rwy_ends[0]
        out_wind_dir: Any = "CALM"
        out_wind_dir_str = w_dir_str or "000"
        crosswind_dir = "CALM"
        max_crosswind = 0.0
    elif is_vrb:
        best_end = rwy_ends[0]
        out_wind_dir = "VRB"
        out_wind_dir_str = "VRB"
        crosswind_dir = "VRB"
        max_crosswind = float(w_spd)
        if w_gust > 0:
            max_gust_crosswind = float(w_gust)
    else:
        numeric_w_dir = int(w_dir_raw)
        out_wind_dir = numeric_w_dir
        out_wind_dir_str = w_dir_str or f"{numeric_w_dir:03d}"
        best_headwind = -999.0
        for r_end in rwy_ends:
            hdg = r_end["heading"]
            rad = math.radians((numeric_w_dir - hdg) % 360)
            hw = round(w_spd * math.cos(rad), 1)
            xw = round(w_spd * math.sin(rad), 1)
            if hw > best_headwind:
                best_headwind = hw
                best_crosswind = xw
                best_end = r_end
        crosswind_dir = "RIGHT" if best_crosswind > 0 else ("LEFT" if best_crosswind < 0 else "HEAD")

        chosen_rad = math.radians((numeric_w_dir - best_end["heading"]) % 360)
        if w_gust > 0:
            gust_headwind = round(w_gust * math.cos(chosen_rad), 1)
            gust_crosswind = round(abs(w_gust * math.sin(chosen_rad)), 1)

        sector_xw = _max_crosswind_in_sector(w_spd, best_end["heading"], var_from, var_to)
        max_crosswind = sector_xw if sector_xw is not None else abs(best_crosswind)
        if w_gust > 0:
            sector_gxw = _max_crosswind_in_sector(w_gust, best_end["heading"], var_from, var_to)
            max_gust_crosswind = sector_gxw if sector_gxw is not None else gust_crosswind

    active_rwy_ident = best_end["ident"]
    active_rwy_heading = best_end["heading"]
    parallel_idents = _parallel_runway_idents(apt_conf, active_rwy_heading, active_rwy_ident)
    crosswind_mag = abs(best_crosswind)

    rain_phenomena = metar_data.get("rain_phenomena", [])
    vicinity_phenomena = metar_data.get("vicinity_phenomena", [])
    has_rain = bool(metar_data.get("has_rain"))
    has_ts = bool(metar_data.get("has_ts"))
    has_cb = bool(metar_data.get("has_cb"))
    has_reduced_vis = bool(metar_data.get("has_reduced_vis"))

    if has_rain and (has_ts or any("TS" in p.upper() for p in rain_phenomena)):
        status = "ACTIVE_THUNDERSTORM"
        condition_label = f"TS ({', '.join(rain_phenomena)})"
        intensity = f"Thunderstorm ({', '.join(rain_phenomena)})"
    elif has_rain:
        status = "ACTIVE_RAIN"
        heavy = any(p.startswith("+") for p in rain_phenomena)
        light = all(p.startswith("-") for p in rain_phenomena)
        qual = "Heavy Rain" if heavy else ("Light Rain" if light else "Rain")
        condition_label = f"{qual} ({', '.join(rain_phenomena)})"
        intensity = condition_label
    elif has_ts or vicinity_phenomena:
        status = "VICINITY_CONVECTION"
        vic_str = ", ".join(vicinity_phenomena) or "TS"
        condition_label = f"Vicinity ({vic_str})"
        intensity = f"Vicinity Convection ({vic_str})"
    elif has_cb:
        status = "CB_TCU_NEARBY"
        condition_label = "CB/TCU Observed"
        intensity = "Convective Clouds (CB/TCU)"
    elif has_reduced_vis:
        status = "LOW_VISIBILITY"
        cause = metar_data.get("reduced_vis_cause") or "Reduced Vis"
        condition_label = f"Low Vis ({metar_data.get('visibility_m', '')}m)"
        intensity = f"Reduced Vis ({cause})"
    else:
        status = "VMC_CLEAR"
        condition_label = "NSW Clear"
        intensity = "NSW Clear"

    model_pop = sounding.get("model_pop") if isinstance(sounding, dict) else None

    return {
        "rwy_ident": apt_conf.get("rwy_ident", active_rwy_ident),
        "rwy_dimensions": apt_conf.get("rwy_dimensions", ""),
        "active_runway_ident": active_rwy_ident,
        "active_runway_heading": active_rwy_heading,
        "parallel_active_idents": parallel_idents,
        "wind_dir": out_wind_dir,
        "wind_dir_str": out_wind_dir_str,
        "wind_spd_kt": w_spd,
        "wind_gust_kt": w_gust,
        "wind_var_from": var_from,
        "wind_var_to": var_to,
        "headwind_kt": best_headwind,
        "crosswind_kt": crosswind_mag,
        "crosswind_dir": crosswind_dir,
        "gust_headwind_kt": gust_headwind,
        "gust_crosswind_kt": gust_crosswind,
        "max_crosswind_kt": max_crosswind,
        "max_gust_crosswind_kt": max_gust_crosswind,
        "status": status,
        "condition_label": condition_label,
        "intensity": intensity,
        "pop_percent": model_pop,
    }

def _extract_raw_text(value: Any) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        return (value.get("raw_text") or value.get("raw_taf") or "").strip()
    return ""

def _extract_metar_entry_dt(item: Dict[str, Any], fallback_utc: datetime) -> Tuple[datetime, datetime]:
    fetched_dt = _parse_iso_utc(item.get("fetched_at_utc")) or fallback_utc
    obs_dt = _parse_iso_utc(item.get("observation_utc")) or _resolve_zulu_datetime(
        item.get("raw_text") or item.get("timestamp_zulu"),
        fetched_dt,
    )
    return (obs_dt or fetched_dt, fetched_dt)

def _extract_taf_entry_dt(item: Dict[str, Any], fallback_utc: datetime) -> Tuple[datetime, datetime]:
    fetched_dt = _parse_iso_utc(item.get("fetched_at_utc")) or fallback_utc
    issue_dt = _parse_iso_utc(item.get("issue_utc")) or _resolve_zulu_datetime(
        item.get("raw_text"),
        fetched_dt,
    )
    return (issue_dt or fetched_dt, fetched_dt)

def decode_taf_payload(raw_taf: str, now_utc: Optional[datetime] = None) -> Optional[Dict[str, Any]]:
    """Shared ICAO/NOAA TAF decoder payload used by both snapshot ingestion and /api/taf."""
    ref_now = _ensure_utc(now_utc)
    if _is_nil_report(raw_taf) or re.search(r'\bCNL\b', (raw_taf or "").upper()):
        return None
    try:
        d_taf = taf_decoder.decode_taf(raw_taf)
        if d_taf.is_nil:
            return None
        r_fc = taf_decoder.get_forecast_for_time(d_taf, ref_now)
        return {
            "icao": d_taf.icao,
            "issue_zulu": d_taf.issue_zulu,
            "valid_str": d_taf.valid_str,
            "active_wind": r_fc.forecast_wind_str,
            "active_vis_m": r_fc.forecast_min_vis_m,
            "active_clouds": r_fc.forecast_clouds_str,
            "has_rain": r_fc.has_forecast_rain,
            "has_ts": r_fc.has_forecast_ts,
            "rain_phenomena": r_fc.forecast_rain_intensity,
            "has_reduced_vis": r_fc.has_forecast_reduced_vis,
            "active_groups": r_fc.active_tempo_groups,
            "active_summary": r_fc.human_summary,
            "prevailing": {
                "wind_str": r_fc.forecast_wind_str,
                "vis_m": r_fc.prevailing.visibility_m,
                "wx": [w.raw for w in r_fc.prevailing.weather],
                "clouds": [c.raw for c in r_fc.prevailing.clouds],
            },
            "all_groups": [
                {"type": g.group_type, "header": g.raw_header, "text": g.raw_text}
                for g in d_taf.groups
            ],
        }
    except Exception:
        return None


def evaluate_taf_discrepancy(taf_text: str, metar_data: Dict[str, Any], now_utc: Optional[datetime] = None) -> Dict[str, Any]:
    """Detects unforecast precipitation, vicinity TS, and reduced visibility using strict TAF decoding."""
    if _is_nil_report(taf_text):
        return {
            "is_alert": False,
            "alert_type": "NORMAL",
            "rain_discrepancy": False,
            "ts_discrepancy": False,
            "vis_discrepancy": False,
            "taf_has_rain": False,
            "taf_has_ts": False,
            "taf_has_low_vis": False,
            "taf_min_vis_m": 9999,
            "active_groups": [],
            "active_summary": "TAF NIL / Unavailable"
        }

    eval_time = _parse_iso_utc(metar_data.get("observation_utc")) or now_utc
    try:
        raw_m = metar_data.get("raw_text", "")
        res = taf_decoder.verify_metar_against_taf(raw_m, taf_text, eval_time)
        return {
            "is_alert": res["is_alert"],
            "alert_type": res["alert_type"],
            "rain_discrepancy": res["rain_discrepancy"],
            "ts_discrepancy": res.get("ts_discrepancy", False),
            "vis_discrepancy": res["vis_discrepancy"],
            "taf_has_rain": res["taf_has_rain"],
            "taf_has_ts": res.get("taf_has_ts", False),
            "taf_has_low_vis": not (res["taf_min_vis_m"] >= 5000),
            "taf_min_vis_m": res["taf_min_vis_m"],
            "active_groups": res["active_groups"],
            "active_summary": res["active_forecast_summary"]
        }
    except Exception:
        upper_t = taf_text.upper()
        taf_has_rain = bool(RAIN_REGEX.search(upper_t))
        taf_has_ts = bool(re.search(r'\b(?:VC)?TS(?:RA|GR|GS)?\b', upper_t))
        taf_vis_match = re.search(r'\b(0\d{3}|[1-4]\d{3})\b', upper_t)
        taf_has_low_vis = bool(taf_vis_match)

        rain_discrepancy = bool(metar_data.get("has_rain")) and not taf_has_rain
        ts_discrepancy = bool(metar_data.get("has_ts")) and not taf_has_ts
        vis_discrepancy = bool(metar_data.get("has_reduced_vis")) and not taf_has_low_vis

        is_alert = rain_discrepancy or ts_discrepancy or vis_discrepancy
        alert_type = "NORMAL"
        if (rain_discrepancy or ts_discrepancy) and vis_discrepancy:
            alert_type = "UNFORECAST_RAIN_AND_LOW_VIS"
        elif rain_discrepancy:
            alert_type = "UNFORECAST_CONVECTIVE_RAIN"
        elif ts_discrepancy:
            alert_type = "UNFORECAST_THUNDERSTORM_VICINITY"
        elif vis_discrepancy:
            alert_type = "UNFORECAST_LOW_VISIBILITY"

        return {
            "is_alert": is_alert,
            "alert_type": alert_type,
            "rain_discrepancy": rain_discrepancy,
            "ts_discrepancy": ts_discrepancy,
            "vis_discrepancy": vis_discrepancy,
            "taf_has_rain": taf_has_rain,
            "taf_has_ts": taf_has_ts,
            "taf_has_low_vis": taf_has_low_vis,
            "taf_min_vis_m": 4000 if taf_has_low_vis else 9999,
            "active_groups": [],
            "active_summary": ""
        }


def _build_archive_index(
    now_utc: datetime,
    max_age_hours: int = 48,
    existing_db: Optional[Dict[str, Any]] = None,
    airports_config: Optional[List[Dict[str, Any]]] = None,
    aliases: Optional[Dict[str, str]] = None,
    is_intl: bool = False,
) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Single-pass archive reader returning newest fresh METAR and TAF per canonical ICAO."""
    metar_cands: Dict[str, List[Tuple[datetime, datetime, int, str]]] = {}
    taf_cands: Dict[str, List[Tuple[datetime, datetime, int, str]]] = {}
    cfg = airports_config if airports_config is not None else (INTERNATIONAL_AIRPORTS_CONFIG if is_intl else AIRPORTS_CONFIG)
    eff_aliases = aliases if aliases is not None else (INTERNATIONAL_ALIASES if is_intl else AIRPORTS_ALIASES)
    valid_icaos = {a["icao"] for a in cfg}

    with DB_LOCK:
        if not is_intl:
            for csv_path in _candidate_csv_paths():
                try:
                    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
                        reader = csv.reader(f)
                        next(reader, None)
                        for row in reader:
                            if len(row) < 6:
                                continue
                            code = row[2].strip().upper()
                            canon = eff_aliases.get(code, code)
                            if canon not in valid_icaos:
                                continue
                            fetch_dt = _parse_iso_utc(row[0])
                            m_raw = row[5].strip()
                            if not _is_nil_report(m_raw):
                                obs_dt = _resolve_zulu_datetime(m_raw or row[4], fetch_dt or now_utc)
                                if _is_fresh_enough(obs_dt, fetch_dt, now_utc, max_age_hours):
                                    eff_dt = obs_dt or fetch_dt
                                    metar_cands.setdefault(canon, []).append((eff_dt, fetch_dt or eff_dt, 0, m_raw))
                            if len(row) >= 7:
                                t_raw = row[6].strip()
                                if not _is_nil_report(t_raw):
                                    issue_dt = _resolve_zulu_datetime(t_raw, fetch_dt or now_utc)
                                    if _is_fresh_enough(issue_dt, fetch_dt, now_utc, max_age_hours):
                                        eff_dt = issue_dt or fetch_dt
                                        taf_cands.setdefault(canon, []).append((eff_dt, fetch_dt or eff_dt, 0, t_raw))
                except Exception:
                    continue

        d = existing_db if existing_db is not None else (load_intl_database() if is_intl else load_database())
        if d:
            db_ref = _parse_iso_utc(d.get("last_live_ingest_utc") or d.get("last_updated_utc")) or now_utc
            for code, apt in (d.get("airports") or {}).items():
                if not isinstance(apt, dict):
                    continue
                canon = eff_aliases.get(code.upper(), code.upper())
                if canon not in valid_icaos:
                    continue
                m_obj = apt.get("latest_metar", {})
                for item in ([m_obj] if isinstance(m_obj, dict) else []) + list(apt.get("metar_history", [])):
                    if not isinstance(item, dict):
                        continue
                    raw = (item.get("raw_text") or "").strip()
                    if _is_nil_report(raw):
                        continue
                    fetch_dt = _parse_iso_utc(item.get("fetched_at_utc")) or db_ref
                    obs_dt = _parse_iso_utc(item.get("observation_utc")) or _resolve_zulu_datetime(raw, fetch_dt)
                    if _is_fresh_enough(obs_dt, fetch_dt, now_utc, max_age_hours):
                        eff_dt = obs_dt or fetch_dt
                        metar_cands.setdefault(canon, []).append((eff_dt, fetch_dt, 1 if item.get("is_live") else 0, raw))

                t_obj = apt.get("active_taf", {})
                for item in ([t_obj] if isinstance(t_obj, dict) else []) + list(apt.get("taf_history", [])):
                    if not isinstance(item, dict):
                        continue
                    raw = (item.get("raw_text") or "").strip()
                    if _is_nil_report(raw):
                        continue
                    fetch_dt = _parse_iso_utc(item.get("fetched_at_utc")) or db_ref
                    issue_dt = _parse_iso_utc(item.get("issue_utc")) or _resolve_zulu_datetime(raw, fetch_dt)
                    if _is_fresh_enough(issue_dt, fetch_dt, now_utc, max_age_hours):
                        eff_dt = issue_dt or fetch_dt
                        taf_cands.setdefault(canon, []).append((eff_dt, fetch_dt, 1 if item.get("is_live") else 0, raw))

    best_m = {
        k: max(v, key=lambda item: (item[0], item[1], item[2]))[3]
        for k, v in metar_cands.items() if v
    }
    best_t = {
        k: max(v, key=lambda item: (item[0], item[1], item[2]))[3]
        for k, v in taf_cands.items() if v
    }
    return best_m, best_t


def _resolve_station_sounding(
    icao: str,
    sounding_by_icao: Optional[Dict[str, Dict[str, Any]]],
    existing_airport: Dict[str, Any],
    now_utc: datetime,
) -> Dict[str, Any]:
    inc = (sounding_by_icao or {}).get(icao)
    if isinstance(inc, dict) and (inc.get("cape") is not None or inc.get("pwat") is not None or inc.get("model_pop") is not None):
        return {
            "cape": inc.get("cape"),
            "cin": inc.get("cin"),
            "pwat": inc.get("pwat"),
            "model_pop": inc.get("model_pop"),
            "model_precip_mm": inc.get("model_precip_mm"),
            "valid_time_utc": inc.get("valid_time_utc") or now_utc.isoformat(),
            "source": inc.get("source") or "Open-Meteo NWP",
            "is_live": bool(inc.get("is_live", True)),
        }
    prev = existing_airport.get("model_sounding")
    if isinstance(prev, dict):
        prev_dt = _parse_iso_utc(prev.get("valid_time_utc"))
        if prev_dt and abs((now_utc - prev_dt).total_seconds()) <= 3 * 3600:
            return {**prev, "is_live": False}
    return {
        "cape": None,
        "cin": None,
        "pwat": None,
        "model_pop": None,
        "model_precip_mm": None,
        "valid_time_utc": None,
        "source": "Unavailable",
        "is_live": False,
    }


def build_database_snapshot(
    fleet_metars: Dict[str, Any],
    fleet_tafs: Dict[str, Any],
    now_utc: Optional[datetime] = None,
    existing_db: Optional[Dict[str, Any]] = None,
    ingest_meta: Optional[Dict[str, Any]] = None,
    sounding_by_icao: Optional[Dict[str, Dict[str, Any]]] = None,
    airports_config: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Generates a full database JSON snapshot for the given airports_config (default: 26 domestic airports)."""
    now_utc = _ensure_utc(now_utc)
    if airports_config is None:
        eff_config = AIRPORTS_CONFIG
        is_intl = False
    else:
        eff_config = airports_config
        is_intl = (eff_config is INTERNATIONAL_AIRPORTS_CONFIG) or (
            bool(eff_config) and all(a["icao"] in INTERNATIONAL_BY_ICAO for a in eff_config)
        )
    eff_aliases = INTERNATIONAL_ALIASES if is_intl else AIRPORTS_ALIASES

    cadence = get_cadence_status(now_utc)
    airports_data = {}
    rain_alert_airports = []
    vis_alert_airports = []
    observed_rain_airports = []

    if existing_db is None:
        existing_db = load_intl_database() if is_intl else load_database()

    all_icaos = [apt["icao"] for apt in eff_config]
    if ingest_meta is None:
        live_metar_icaos = {
            icao for icao in all_icaos
            if not _is_nil_report(_extract_raw_text((fleet_metars or {}).get(icao)))
        }
        live_taf_icaos = {
            icao for icao in all_icaos
            if not _is_nil_report(_extract_raw_text((fleet_tafs or {}).get(icao)))
        }
        metar_live = bool(live_metar_icaos)
        overall_is_live = bool(live_metar_icaos or live_taf_icaos)
        ingest_error = None
    else:
        overall_is_live = bool(ingest_meta.get("is_live", False))
        metar_live = bool(ingest_meta.get("metar_live", overall_is_live))
        if "live_metar_icaos" in ingest_meta:
            live_metar_icaos = set(ingest_meta.get("live_metar_icaos") or [])
        else:
            live_metar_icaos = {
                icao for icao in all_icaos
                if metar_live and not _is_nil_report(_extract_raw_text((fleet_metars or {}).get(icao)))
            }
        live_taf_icaos = set(ingest_meta.get("live_taf_icaos") or [])
        ingest_error = ingest_meta.get("error")

    prev_db_updated = _parse_iso_utc(
        (existing_db.get("last_live_ingest_utc") or existing_db.get("last_updated_utc")) if existing_db else None
    )
    arch_metars_by_icao, arch_tafs_by_icao = _build_archive_index(
        now_utc,
        max_age_hours=48,
        existing_db=existing_db,
        airports_config=eff_config,
        aliases=eff_aliases,
        is_intl=is_intl,
    )
    sounding_live = any(
        isinstance(v, dict) and v.get("is_live") is True
        for v in (sounding_by_icao or {}).values()
    ) or bool(sounding_by_icao)

    for apt in eff_config:
        icao = apt["icao"]
        existing_airport = existing_db.get("airports", {}).get(icao, {}) if existing_db else {}

        # --- Resolve latest METAR without allowing stale archive data to overwrite newer observations ---
        prev_m_obj = existing_airport.get("latest_metar", {})
        prev_m_raw = (prev_m_obj.get("raw_text") or "").strip()
        prev_m_fetched = _parse_iso_utc(prev_m_obj.get("fetched_at_utc")) or prev_db_updated
        prev_m_obs = _parse_iso_utc(prev_m_obj.get("observation_utc")) or (
            _resolve_zulu_datetime(prev_m_raw, prev_m_fetched or now_utc) if not _is_nil_report(prev_m_raw) else None
        )
        prev_m_fresh = (not _is_nil_report(prev_m_raw)) and _is_fresh_enough(prev_m_obs, prev_m_fetched, now_utc, 48)

        inc_m_raw = _extract_raw_text((fleet_metars or {}).get(icao))
        inc_m_is_live = (icao in live_metar_icaos) and (not _is_nil_report(inc_m_raw))
        inc_m_obs = _resolve_zulu_datetime(inc_m_raw, now_utc) if not _is_nil_report(inc_m_raw) else None
        inc_m_fresh = (not _is_nil_report(inc_m_raw)) and _is_fresh_enough(
            inc_m_obs, now_utc if inc_m_is_live else None, now_utc, 48
        )

        if inc_m_is_live and inc_m_fresh:
            if prev_m_fresh and prev_m_obs and inc_m_obs and prev_m_obs > inc_m_obs:
                raw_m = prev_m_raw
                m_is_live = False
                m_fetched_at = prev_m_fetched.isoformat() if prev_m_fetched else now_utc.isoformat()
                m_obs_dt = prev_m_obs
            else:
                raw_m = inc_m_raw
                m_is_live = True
                m_fetched_at = now_utc.isoformat()
                m_obs_dt = inc_m_obs
        else:
            candidates_m: List[Tuple[datetime, datetime, str, str]] = []
            if prev_m_fresh:
                eff_dt = prev_m_obs or prev_m_fetched or now_utc
                f_dt = prev_m_fetched or eff_dt
                candidates_m.append((eff_dt, f_dt, prev_m_raw, f_dt.isoformat()))
            if inc_m_fresh and inc_m_obs:
                candidates_m.append((inc_m_obs, inc_m_obs, inc_m_raw, now_utc.isoformat()))
            arch_m = arch_metars_by_icao.get(icao)
            if arch_m and not _is_nil_report(arch_m):
                arch_obs = _resolve_zulu_datetime(arch_m, now_utc) or now_utc
                candidates_m.append((arch_obs, arch_obs, arch_m, now_utc.isoformat()))
            if candidates_m:
                candidates_m.sort(key=lambda item: (item[0], item[1]), reverse=True)
                best_obs, _, raw_m, m_fetched_at = candidates_m[0]
                m_is_live = False
                m_obs_dt = best_obs
            else:
                raw_m = f"METAR {icao} NIL"
                m_is_live = False
                m_fetched_at = now_utc.isoformat()
                m_obs_dt = None

        # --- Resolve latest TAF without overwriting newer live TAFs with stale/synthetic data ---
        prev_t_obj = existing_airport.get("active_taf", {})
        prev_t_raw = (prev_t_obj.get("raw_text") or "").strip()
        prev_t_fetched = _parse_iso_utc(prev_t_obj.get("fetched_at_utc")) or prev_db_updated
        prev_t_issue = _parse_iso_utc(prev_t_obj.get("issue_utc")) or (
            _resolve_zulu_datetime(prev_t_raw, prev_t_fetched or now_utc) if not _is_nil_report(prev_t_raw) else None
        )
        prev_t_fresh = (not _is_nil_report(prev_t_raw)) and _is_fresh_enough(prev_t_issue, prev_t_fetched, now_utc, 48)

        inc_t_raw = _extract_raw_text((fleet_tafs or {}).get(icao))
        inc_t_is_live = (icao in live_taf_icaos) and (not _is_nil_report(inc_t_raw))
        inc_t_issue = _resolve_zulu_datetime(inc_t_raw, now_utc) if not _is_nil_report(inc_t_raw) else None
        inc_t_fresh = (not _is_nil_report(inc_t_raw)) and _is_fresh_enough(
            inc_t_issue, now_utc if inc_t_is_live else None, now_utc, 48
        )

        if inc_t_is_live and inc_t_fresh:
            if (
                prev_t_fresh
                and prev_t_issue
                and inc_t_issue
                and prev_t_issue > inc_t_issue
                and "AMD" not in inc_t_raw.upper()
                and "COR" not in inc_t_raw.upper()
            ):
                raw_t = prev_t_raw
                t_is_live = False
                t_fetched_at = prev_t_fetched.isoformat() if prev_t_fetched else now_utc.isoformat()
                t_issue_dt = prev_t_issue
            else:
                raw_t = inc_t_raw
                t_is_live = True
                t_fetched_at = now_utc.isoformat()
                t_issue_dt = inc_t_issue
        else:
            candidates_t: List[Tuple[datetime, datetime, str, str]] = []
            if prev_t_fresh:
                eff_dt = prev_t_issue or prev_t_fetched or now_utc
                f_dt = prev_t_fetched or eff_dt
                candidates_t.append((eff_dt, f_dt, prev_t_raw, f_dt.isoformat()))
            if ingest_meta is None and inc_t_fresh and inc_t_issue:
                candidates_t.append((inc_t_issue, inc_t_issue, inc_t_raw, now_utc.isoformat()))
            arch_t = arch_tafs_by_icao.get(icao)
            if arch_t and not _is_nil_report(arch_t):
                arch_issue = _resolve_zulu_datetime(arch_t, now_utc) or now_utc
                candidates_t.append((arch_issue, arch_issue, arch_t, now_utc.isoformat()))
            if candidates_t:
                candidates_t.sort(key=lambda item: (item[0], item[1]), reverse=True)
                best_issue, _, raw_t, t_fetched_at = candidates_t[0]
                t_is_live = False
                t_issue_dt = best_issue
            else:
                raw_t = f"TAF {icao} NIL"
                t_is_live = False
                t_fetched_at = now_utc.isoformat()
                t_issue_dt = None

        parsed_m = parse_metar(raw_m, now_utc=m_obs_dt or now_utc)
        parsed_m["is_live"] = m_is_live
        parsed_m["fetched_at_utc"] = m_fetched_at
        parsed_m["observation_utc"] = m_obs_dt.isoformat() if m_obs_dt else None
        parsed_m["source"] = (
            "NOAA Aviation Weather Center Fleet Stream"
            if m_is_live
            else ("Unavailable (NIL)" if _is_nil_report(raw_m) else "Local Station Archive")
        )

        sounding_obj = _resolve_station_sounding(icao, sounding_by_icao, existing_airport, now_utc)
        vector_data = compute_tactical_vector(icao, parsed_m, sounding=sounding_obj)
        discrepancy = evaluate_taf_discrepancy(raw_t, parsed_m, now_utc)

        decoded_t_info = decode_taf_payload(raw_t, now_utc=now_utc)

        if parsed_m["has_rain"]:
            observed_rain_airports.append({
                "icao": icao,
                "name": apt["name"],
                "intensity": vector_data["intensity"],
                "taf_covered": not discrepancy["rain_discrepancy"]
            })
        if discrepancy["rain_discrepancy"] or discrepancy.get("ts_discrepancy"):
            rain_alert_airports.append({
                "icao": icao,
                "name": apt["name"],
                "intensity": vector_data["intensity"],
                "rwy": apt["rwy"]
            })
        if parsed_m["has_reduced_vis"]:
            vis_alert_airports.append({
                "icao": icao,
                "name": apt["name"],
                "visibility_m": parsed_m["visibility_m"],
                "cause": parsed_m["reduced_vis_cause"],
                "rwy": apt["rwy"]
            })

        # Historical METAR & TAF persistence per airport: full-history dedup + chronological sort
        m_dedup: Dict[Tuple[str, str, str], Tuple[Tuple[datetime, datetime], Dict[str, Any]]] = {}
        for item in existing_airport.get("metar_history", []):
            if not isinstance(item, dict) or _is_nil_report(item.get("raw_text")):
                continue
            item_obs, item_fetched = _extract_metar_entry_dt(item, now_utc)
            item_date = item_obs.strftime("%Y-%m-%d")
            key = (item_date, item.get("timestamp_zulu", ""), item.get("raw_text", "").strip())
            m_dedup[key] = ((item_obs, item_fetched), item)

        m_zulu = parsed_m.get("timestamp_zulu", "")
        if not _is_nil_report(raw_m):
            m_obs_eff = m_obs_dt or _parse_iso_utc(m_fetched_at) or now_utc
            m_key = (m_obs_eff.strftime("%Y-%m-%d"), m_zulu, raw_m.strip())
            if m_key not in m_dedup:
                m_entry = {
                    "timestamp_zulu": m_zulu,
                    "observation_utc": m_obs_dt.isoformat() if m_obs_dt else None,
                    "fetched_at_utc": m_fetched_at,
                    "is_live": m_is_live,
                    "raw_text": raw_m,
                    "wind_dir": parsed_m.get("wind_dir", "CALM"),
                    "wind_dir_str": parsed_m.get("wind_dir_str", ""),
                    "wind_speed_kt": parsed_m.get("wind_speed_kt", 0),
                    "wind_gust_kt": parsed_m.get("wind_gust_kt", 0),
                    "wind_var_from": parsed_m.get("wind_var_from"),
                    "wind_var_to": parsed_m.get("wind_var_to"),
                    "visibility_m": int(parsed_m.get("visibility_m", 9999)),
                    "weather_phenomena": parsed_m.get("weather_tokens", []),
                    "temp_c": parsed_m.get("temp_c"),
                    "dewpoint_c": parsed_m.get("dewpoint_c"),
                    "qnh_hpa": parsed_m.get("qnh_hpa"),
                    "active_runway": vector_data.get("active_runway_ident", ""),
                    "headwind_kt": vector_data.get("headwind_kt", 0.0),
                    "crosswind_kt": vector_data.get("crosswind_kt", 0.0),
                    "crosswind_dir": vector_data.get("crosswind_dir", "HEAD"),
                    "max_crosswind_kt": vector_data.get("max_crosswind_kt"),
                }
                m_dedup[m_key] = ((m_obs_eff, _parse_iso_utc(m_fetched_at) or now_utc), m_entry)

        existing_m_hist = [
            pair[1] for pair in sorted(m_dedup.values(), key=lambda x: x[0])
        ][-100:]

        t_dedup: Dict[Tuple[str, str, str], Tuple[Tuple[datetime, datetime], Dict[str, Any]]] = {}
        for item in existing_airport.get("taf_history", []):
            if not isinstance(item, dict) or _is_nil_report(item.get("raw_text")):
                continue
            item_issue, item_fetched = _extract_taf_entry_dt(item, now_utc)
            item_date = item_issue.strftime("%Y-%m-%d")
            key = (item_date, item.get("issue_zulu", ""), item.get("raw_text", "").strip())
            t_dedup[key] = ((item_issue, item_fetched), item)

        t_issue = decoded_t_info.get("issue_zulu", "") if decoded_t_info else ""
        if not _is_nil_report(raw_t):
            t_issue_eff = t_issue_dt or _parse_iso_utc(t_fetched_at) or now_utc
            t_key = (t_issue_eff.strftime("%Y-%m-%d"), t_issue, raw_t.strip())
            if t_key not in t_dedup:
                t_entry = {
                    "issue_zulu": t_issue,
                    "issue_utc": t_issue_dt.isoformat() if t_issue_dt else None,
                    "fetched_at_utc": t_fetched_at,
                    "is_live": t_is_live,
                    "raw_text": raw_t,
                    "valid_str": decoded_t_info.get("valid_str", "") if decoded_t_info else "",
                    "active_summary": decoded_t_info.get("active_summary", "") if decoded_t_info else ""
                }
                t_dedup[t_key] = ((t_issue_eff, _parse_iso_utc(t_fetched_at) or now_utc), t_entry)

        existing_t_hist = [
            pair[1] for pair in sorted(t_dedup.values(), key=lambda x: x[0])
        ][-50:]

        live_taf_src = "ICAO GTS Network (NOAA AWC)" if is_intl else "ICAO GTS Network (NOAA AWC / TMD Aeromet)"
        t_source = (
            live_taf_src
            if t_is_live
            else ("Unavailable (NIL)" if _is_nil_report(raw_t) else "Local Station TAF Archive")
        )

        apt_entry = {
            "icao": icao,
            "name": apt["name"],
            "region": apt["region"],
            "rwy": apt["rwy"],
            "rwy_ident": apt["rwy_ident"],
            "rwy_dimensions": apt["rwy_dimensions"],
            "runways": apt["runways"],
            "radar": apt["radar_name"],
            "radar_name": apt["radar_name"],
            "radar_url": apt["radar_url"],
            "is_neighbor_radar": apt["is_neighbor_radar"],
            "lat": apt["lat"],
            "lon": apt["lon"],
            "latest_metar": parsed_m,
            "active_taf": {
                "raw_text": raw_t,
                "is_live": t_is_live,
                "source": t_source,
                "fetched_at_utc": t_fetched_at,
                "issue_utc": t_issue_dt.isoformat() if t_issue_dt else None,
                "decoded": decoded_t_info
            },
            "discrepancy": discrepancy,
            "tactical_runway_vector": vector_data,
            "model_sounding": sounding_obj,
            "metar_history": existing_m_hist,
            "taf_history": existing_t_hist
        }
        if apt.get("aliases"):
            apt_entry["aliases"] = list(apt["aliases"])
        airports_data[icao] = apt_entry

    total_alerts = len(rain_alert_airports) + len(vis_alert_airports)

    # Real Forecast Skill Verification: Official Active TAF vs Observed Station METAR (skipping NIL reports)
    hits = 0
    misses = 0
    fa = 0
    cn = 0
    for a in airports_data.values():
        if _is_nil_report(a["latest_metar"].get("raw_text")) or _is_nil_report(a["active_taf"].get("raw_text")):
            continue
        obs_rain = bool(a["latest_metar"].get("has_rain"))
        taf_rain = bool(a["discrepancy"].get("taf_has_rain"))
        if taf_rain and obs_rain:
            hits += 1
        elif obs_rain and not taf_rain:
            misses += 1
        elif taf_rain and not obs_rain:
            fa += 1
        else:
            cn += 1

    sample_size = hits + misses + fa + cn
    pod = round((hits / (hits + misses) * 100), 1) if (hits + misses) > 0 else None
    far = round((fa / (hits + fa) * 100), 1) if (hits + fa) > 0 else None
    csi = round((hits / (hits + misses + fa) * 100), 1) if (hits + misses + fa) > 0 else None

    date_prefix = now_utc.strftime("%Y-%m-%d")
    current_verification_cycle = {
        "cycle_zulu": f"{date_prefix} {now_utc.hour:02d}{now_utc.minute:02d}Z",
        "timestamp_utc": now_utc.isoformat(),
        "methodology": "OFFICIAL_TAF_VS_METAR",
        "sample_size": sample_size,
        "hits": hits,
        "misses": misses,
        "false_alarms": fa,
        "correct_negatives": cn,
        "pod_percent": pod,
        "far_percent": far,
        "csi_percent": csi,
        "taf_deficits": misses,
    }

    # Retain only genuine non-circular verification cycles
    v_by_cycle: Dict[str, Dict[str, Any]] = {}
    if existing_db and "verification_history" in existing_db:
        for item in existing_db.get("verification_history", []):
            if (
                isinstance(item, dict)
                and item.get("cycle_zulu")
                and item.get("methodology") == "OFFICIAL_TAF_VS_METAR"
            ):
                v_by_cycle[item["cycle_zulu"]] = item
    v_by_cycle[current_verification_cycle["cycle_zulu"]] = current_verification_cycle
    verification_history = sorted(
        v_by_cycle.values(),
        key=lambda item: _parse_iso_utc(item.get("timestamp_utc")) or datetime.min.replace(tzinfo=timezone.utc),
    )[-100:]

    # Global time-series archive across cycles (dated key prevents monthly collisions)
    slot_min = "40" if now_utc.minute >= 40 else ("10" if now_utc.minute >= 10 else "00")
    cycle_slot = f"{date_prefix} {now_utc.hour:02d}{slot_min}Z"
    cycle_record = {
        "cycle_zulu": cycle_slot,
        "timestamp_utc": now_utc.isoformat(),
        "is_live": overall_is_live,
        "total_airports": len(airports_data),
        "rain_alerts": len(rain_alert_airports),
        "vis_alerts": len(vis_alert_airports),
        "observations": {
            icao: {
                "metar_zulu": a["latest_metar"]["timestamp_zulu"],
                "metar_raw": a["latest_metar"]["raw_text"],
                "taf_raw": a["active_taf"]["raw_text"],
                "active_rwy": a["tactical_runway_vector"].get("active_runway_ident"),
                "hw_kt": a["tactical_runway_vector"]["headwind_kt"],
                "xw_kt": a["tactical_runway_vector"]["crosswind_kt"],
                "xw_dir": a["tactical_runway_vector"]["crosswind_dir"],
                "gust_kt": a["tactical_runway_vector"].get("wind_gust_kt", 0),
                "pop": a["tactical_runway_vector"]["pop_percent"],
                "status": a["tactical_runway_vector"]["status"],
                "vis_m": a["latest_metar"]["visibility_m"],
                "taf_has_rain": a["discrepancy"]["taf_has_rain"],
                "rain_alert": a["discrepancy"]["rain_discrepancy"],
            }
            for icao, a in airports_data.items()
        }
    }
    archive_by_slot: Dict[str, Dict[str, Any]] = {}
    if existing_db and "metar_taf_archive" in existing_db:
        for item in existing_db.get("metar_taf_archive", []):
            if isinstance(item, dict) and item.get("cycle_zulu"):
                archive_by_slot[item["cycle_zulu"]] = item
    archive_by_slot[cycle_slot] = cycle_record
    existing_archive = sorted(
        archive_by_slot.values(),
        key=lambda item: _parse_iso_utc(item.get("timestamp_utc")) or datetime.min.replace(tzinfo=timezone.utc),
    )[-100:]

    prev_live_ingest = existing_db.get("last_live_ingest_utc") if existing_db else None
    last_live_ingest_utc = now_utc.isoformat() if overall_is_live else prev_live_ingest

    return {
        "version": "2.1-unified",
        "last_updated_utc": now_utc.isoformat(),
        "last_live_ingest_utc": last_live_ingest_utc,
        "is_live": overall_is_live,
        "metar_live": metar_live,
        "sounding_live": sounding_live,
        "ingest_error": ingest_error,
        "cadence": cadence,
        "global_alerts": {
            "rain_alerts": rain_alert_airports,
            "vis_alerts": vis_alert_airports,
            "observed_rain_airports": observed_rain_airports,
            "total_alerts": total_alerts,
            "observed_rain_count": len(observed_rain_airports)
        },
        "airports": airports_data,
        "current_verification": current_verification_cycle,
        "verification_history": verification_history,
        "metar_taf_archive": existing_archive
    }

def _csv_row_dedup_key(utc_date: str, icao: str, m_time: str, taf_raw: str) -> Tuple[str, str, str, str]:
    taf_hash = hashlib.sha1((taf_raw or "").strip().encode("utf-8")).hexdigest()[:12]
    return (utc_date, icao, m_time, taf_hash)

def _read_csv_existing_keys(csv_path: str) -> set:
    keys = set()
    if not os.path.isfile(csv_path):
        return keys
    try:
        with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
            reader = csv.reader(f)
            next(reader, None)
            for row in reader:
                if len(row) >= 7:
                    fetch_dt = _parse_iso_utc(row[0])
                    m_raw = row[5].strip()
                    m_time = row[4].strip()
                    obs_dt = _resolve_zulu_datetime(m_raw or m_time, fetch_dt) if fetch_dt else None
                    utc_date = (obs_dt or fetch_dt).strftime("%Y-%m-%d") if (obs_dt or fetch_dt) else row[0][:10]
                    keys.add(_csv_row_dedup_key(utc_date, row[2].strip(), m_time, row[6]))
    except Exception:
        pass
    return keys

def append_to_csv_archive(airports_data: Dict[str, Any], now_utc: datetime) -> int:
    """
    Appends new METAR and TAF observations to observations_archive.csv idempotently.
    Returns the number of new rows added.
    """
    now_utc = _ensure_utc(now_utc)
    headers = [
        "fetch_timestamp_utc", "cycle_zulu", "icao", "airport_name",
        "metar_time_zulu", "metar_raw", "taf_raw",
        "wind_dir", "wind_spd_kt", "vis_m", "weather_phenomena",
        "active_runway", "headwind_kt", "crosswind_kt", "crosswind_dir",
        "discrepancy_alert"
    ]

    with DB_LOCK:
        target_csv = ARCHIVE_CSV_FILE
        fallback_csv = _get_fallback_csv_path()

        # Check writability of primary CSV target; fall back cleanly to /tmp on read-only filesystems
        try:
            parent_dir = os.path.dirname(os.path.abspath(target_csv))
            if not os.path.isdir(parent_dir):
                os.makedirs(parent_dir, exist_ok=True)
            with open(target_csv, "a", encoding="utf-8"):
                pass
        except (OSError, PermissionError):
            target_csv = fallback_csv
            try:
                fb_dir = os.path.dirname(os.path.abspath(target_csv))
                os.makedirs(fb_dir, exist_ok=True)
                if not os.path.isfile(target_csv) and os.path.isfile(ARCHIVE_CSV_FILE):
                    with open(ARCHIVE_CSV_FILE, "r", encoding="utf-8", errors="replace") as src_f:
                        seed_content = src_f.read()
                    with open(target_csv, "w", encoding="utf-8", newline="") as dst_f:
                        dst_f.write(seed_content)
            except (OSError, PermissionError):
                return 0

        file_exists = os.path.isfile(target_csv) and os.path.getsize(target_csv) > 0
        existing_keys = _read_csv_existing_keys(target_csv)

        slot_min = "40" if now_utc.minute >= 40 else ("10" if now_utc.minute >= 10 else "00")
        cycle_zulu = f"{now_utc.strftime('%Y-%m-%d')} {now_utc.hour:02d}{slot_min}Z"
        new_rows = []

        for icao, data in airports_data.items():
            m = data.get("latest_metar", {})
            v = data.get("tactical_runway_vector", {})
            d = data.get("discrepancy", {})
            t = data.get("active_taf", {})

            m_raw = (m.get("raw_text") or "").strip()
            t_raw = (t.get("raw_text") or "").strip()
            if _is_nil_report(m_raw) and _is_nil_report(t_raw):
                continue

            m_time = m.get("timestamp_zulu", "")
            ref_dt = _parse_iso_utc(m.get("fetched_at_utc")) or now_utc
            obs_dt = _resolve_zulu_datetime(m_raw or m_time, ref_dt) if not _is_nil_report(m_raw) else None
            utc_date = (obs_dt or ref_dt).strftime("%Y-%m-%d")

            row_key = _csv_row_dedup_key(utc_date, icao, m_time, t_raw)
            if row_key in existing_keys:
                continue

            wx_str = ", ".join(m.get("rain_phenomena", []) + m.get("mist_phenomena", [])) or "NSW"
            alert_str = "UNFORECAST_RAIN" if d.get("rain_discrepancy") else ("LOW_VIS_ALERT" if m.get("has_reduced_vis") else "NORMAL")
            active_rwy = v.get("active_runway_ident", v.get("active_rwy", ""))

            new_rows.append([
                now_utc.isoformat(),
                cycle_zulu,
                icao,
                data.get("name", ""),
                m_time,
                m_raw,
                t_raw,
                m.get("wind_dir", ""),
                m.get("wind_speed_kt", ""),
                m.get("visibility_m", ""),
                wx_str,
                active_rwy,
                v.get("headwind_kt", ""),
                v.get("crosswind_kt", ""),
                v.get("crosswind_dir", ""),
                alert_str
            ])
            existing_keys.add(row_key)

        if new_rows:
            try:
                with open(target_csv, "a", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    if not file_exists:
                        writer.writerow(headers)
                    writer.writerows(new_rows)
            except (OSError, PermissionError):
                return 0

        return len(new_rows)

def _candidate_csv_paths() -> List[str]:
    paths = []
    for p in (ARCHIVE_CSV_FILE, _get_fallback_csv_path()):
        ap = os.path.abspath(p)
        if ap not in paths and os.path.isfile(ap):
            paths.append(ap)
    return paths

def _target_icaos_for_lookup(icao: str, aliases: Optional[Dict[str, str]] = None) -> set:
    code = (icao or "").upper()
    eff_aliases = aliases if aliases is not None else ALL_ALIASES
    canonical = eff_aliases.get(code, code)
    targets = {code, canonical}
    for alias, target in eff_aliases.items():
        if target == canonical:
            targets.add(alias)
    return targets

def _collect_archive_candidates(
    icao: str,
    kind: str,
    max_age_hours: Optional[int],
    now_utc: datetime,
    existing_db: Optional[Dict[str, Any]] = None,
    is_intl: Optional[bool] = None,
) -> List[Tuple[datetime, datetime, int, str]]:
    """Shared collector for archived METAR ('metar') or TAF ('taf') candidates within max_age_hours."""
    eff_intl = is_international_icao(icao) if is_intl is None else bool(is_intl)
    eff_aliases = INTERNATIONAL_ALIASES if eff_intl else AIRPORTS_ALIASES
    targets = _target_icaos_for_lookup(icao, aliases=eff_aliases)
    candidates: List[Tuple[datetime, datetime, int, str]] = []
    csv_col = 5 if kind == "metar" else 6
    obj_key = "latest_metar" if kind == "metar" else "active_taf"
    hist_key = "metar_history" if kind == "metar" else "taf_history"
    dt_field = "observation_utc" if kind == "metar" else "issue_utc"

    with DB_LOCK:
        if not eff_intl:
            for csv_path in _candidate_csv_paths():
                try:
                    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
                        reader = csv.reader(f)
                        next(reader, None)
                        for row in reader:
                            if len(row) > csv_col and row[2].strip().upper() in targets:
                                raw = row[csv_col].strip()
                                if _is_nil_report(raw):
                                    continue
                                fetch_dt = _parse_iso_utc(row[0])
                                hint = (raw or row[4]) if kind == "metar" else raw
                                obs_dt = _resolve_zulu_datetime(hint, fetch_dt or now_utc)
                                if not _is_fresh_enough(obs_dt, fetch_dt, now_utc, max_age_hours):
                                    continue
                                eff_dt = obs_dt or fetch_dt
                                candidates.append((eff_dt, fetch_dt or eff_dt, 0, raw))
                except Exception:
                    pass

        d = existing_db if existing_db is not None else (load_intl_database() if eff_intl else load_database())
        if d:
            db_ref = _parse_iso_utc(d.get("last_live_ingest_utc") or d.get("last_updated_utc")) or now_utc
            for code in targets:
                apt = d.get("airports", {}).get(code, {})
                if not isinstance(apt, dict):
                    continue
                cur_obj = apt.get(obj_key, {})
                items = ([cur_obj] if isinstance(cur_obj, dict) else []) + list(apt.get(hist_key, []))
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    raw = (item.get("raw_text") or "").strip()
                    if _is_nil_report(raw):
                        continue
                    fetch_dt = _parse_iso_utc(item.get("fetched_at_utc")) or db_ref
                    obs_dt = _parse_iso_utc(item.get(dt_field)) or _resolve_zulu_datetime(raw, fetch_dt)
                    if _is_fresh_enough(obs_dt, fetch_dt, now_utc, max_age_hours):
                        eff_dt = obs_dt or fetch_dt
                        candidates.append((eff_dt, fetch_dt, 1 if item.get("is_live") else 0, raw))
    return candidates


def get_latest_metar_from_archive(
    icao: str,
    max_age_hours: Optional[int] = 48,
    now_utc: Optional[datetime] = None,
    existing_db: Optional[Dict[str, Any]] = None,
    is_intl: Optional[bool] = None,
) -> Optional[str]:
    """Retrieves the most recent genuine actual METAR on record for this airport within max_age_hours."""
    candidates = _collect_archive_candidates(
        icao, "metar", max_age_hours, _ensure_utc(now_utc), existing_db=existing_db, is_intl=is_intl
    )
    if not candidates:
        return None
    return max(candidates, key=lambda item: (item[0], item[1], item[2]))[3]


def get_latest_taf_from_archive(
    icao: str,
    max_age_hours: Optional[int] = 48,
    now_utc: Optional[datetime] = None,
    existing_db: Optional[Dict[str, Any]] = None,
    is_intl: Optional[bool] = None,
) -> Optional[str]:
    """Retrieves the most recent published TAF on record for this airport within max_age_hours."""
    candidates = _collect_archive_candidates(
        icao, "taf", max_age_hours, _ensure_utc(now_utc), existing_db=existing_db, is_intl=is_intl
    )
    if not candidates:
        return None
    return max(candidates, key=lambda item: (item[0], item[1], item[2]))[3]


def match_taf_for_observation(
    icao: str,
    obs_dt: datetime,
    existing_db: Optional[Dict[str, Any]] = None,
    extra_tafs: Optional[List[str]] = None,
    is_intl: Optional[bool] = None,
) -> Optional[Tuple[str, str, str]]:
    """
    Finds the newest stored/live TAF for `icao` whose valid period covers `obs_dt`
    and was issued at or before `obs_dt` (+30m tolerance). Returns (raw_taf, issue_zulu, valid_str).
    """
    obs_dt = _ensure_utc(obs_dt)
    candidates = _collect_archive_candidates(
        icao, "taf", max_age_hours=72, now_utc=obs_dt, existing_db=existing_db, is_intl=is_intl
    )
    raw_by_text: Dict[str, datetime] = {}
    for eff_dt, _, _, raw in candidates:
        clean = " ".join(raw.split())
        if clean and (clean not in raw_by_text or eff_dt > raw_by_text[clean]):
            raw_by_text[clean] = eff_dt
    for raw in (extra_tafs or []):
        clean = " ".join((raw or "").split())
        if clean and not _is_nil_report(clean) and clean not in raw_by_text:
            raw_by_text[clean] = _resolve_zulu_datetime(clean, obs_dt) or obs_dt

    best: Optional[Tuple[Tuple[int, int, datetime, int], Tuple[str, str, str]]] = None
    for raw_t, ref_issue_dt in raw_by_text.items():
        try:
            d_taf = taf_decoder.decode_taf(raw_t)
        except Exception:
            continue
        if d_taf.is_nil:
            continue
        issue_dt = taf_decoder._resolve_taf_datetime(d_taf.issue_day, d_taf.issue_hour, d_taf.issue_minute, ref_issue_dt)
        anchor = issue_dt or ref_issue_dt
        val_start = taf_decoder._resolve_taf_datetime(d_taf.valid_start_day, d_taf.valid_start_hour, 0, anchor)
        val_end = (
            taf_decoder._resolve_taf_datetime(d_taf.valid_end_day, d_taf.valid_end_hour, 0, val_start + timedelta(hours=12))
            if val_start is not None else None
        )
        if val_start is None or val_end is None:
            continue
        in_valid = val_start <= obs_dt < val_end
        issued_before = (issue_dt is not None and issue_dt <= obs_dt + timedelta(minutes=30))
        if not (in_valid or (issued_before and obs_dt < val_end)):
            continue
        strict_in_window = 1 if in_valid else 0
        strict_issued = 1 if (issue_dt is not None and issue_dt <= obs_dt) else 0
        mod_rank = 2 if d_taf.is_corrected else (1 if d_taf.is_amended else 0)
        score = (strict_in_window, strict_issued, issue_dt or val_start, mod_rank)
        if best is None or score > best[0]:
            best = (score, (raw_t, d_taf.issue_zulu, d_taf.valid_str))

    return best[1] if best else None


def verify_observation_against_history(
    icao: str,
    parsed_metar: Dict[str, Any],
    now_utc: Optional[datetime] = None,
    existing_db: Optional[Dict[str, Any]] = None,
    extra_tafs: Optional[List[str]] = None,
    is_intl: Optional[bool] = None,
) -> Optional[Dict[str, Any]]:
    """Evaluates a single METAR observation against the time-matched TAF valid at its observation_utc."""
    ref_now = _ensure_utc(now_utc)
    raw_m = (parsed_metar.get("raw_text") or "").strip()
    if _is_nil_report(raw_m):
        return None
    obs_dt = _parse_iso_utc(parsed_metar.get("observation_utc")) or _resolve_zulu_datetime(raw_m, ref_now) or ref_now
    matched = match_taf_for_observation(icao, obs_dt, existing_db=existing_db, extra_tafs=extra_tafs, is_intl=is_intl)
    if not matched:
        return None
    raw_t, issue_zulu, valid_str = matched
    try:
        res = taf_decoder.verify_metar_against_taf(raw_m, raw_t, obs_dt)
    except Exception:
        return None

    m_rain = bool(res.get("metar_has_rain"))
    t_rain = bool(res.get("taf_has_rain"))
    m_low_vis = int(parsed_metar.get("visibility_m", 9999)) < 5000
    t_low_vis = int(res.get("taf_min_vis_m", 9999)) < 5000

    if m_rain and t_rain:
        verdict = "FORECAST_HIT"
    elif m_rain and not t_rain:
        verdict = "TAF_DEFICIT"
    elif not m_rain and t_rain:
        verdict = "TAF_FALSE_ALARM"
    elif m_low_vis and not t_low_vis:
        verdict = "UNFORECAST_LOW_VIS"
    else:
        verdict = "MATCHED"

    return {
        "raw_text": raw_t,
        "issue_zulu": issue_zulu,
        "valid_str": valid_str,
        "verdict": verdict,
        "taf_has_rain": t_rain,
        "taf_has_ts": bool(res.get("taf_has_ts", False)),
        "taf_min_vis_m": int(res.get("taf_min_vis_m", 9999)),
        "active_summary": res.get("active_forecast_summary", ""),
        "rain_discrepancy": bool(res.get("rain_discrepancy", False)),
        "ts_discrepancy": bool(res.get("ts_discrepancy", False)),
        "vis_discrepancy": bool(res.get("vis_discrepancy", False)),
    }


def export_archive_csv() -> str:
    """Returns the full contents of observations_archive.csv."""
    with DB_LOCK:
        best_content = None
        best_score = None
        for csv_path in _candidate_csv_paths():
            try:
                mtime = os.path.getmtime(csv_path)
                with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
                    content = f.read()
                score = (len(content.splitlines()), mtime)
                if best_score is None or score > best_score:
                    best_score = score
                    best_content = content
            except Exception:
                continue
        if best_content is not None:
            return best_content
    return "fetch_timestamp_utc,cycle_zulu,icao,airport_name,metar_time_zulu,metar_raw,taf_raw,wind_dir,wind_spd_kt,vis_m,weather_phenomena,active_runway,headwind_kt,crosswind_kt,crosswind_dir,discrepancy_alert\n"


def _save_db_to_paths(primary_path: str, fallback_path: str, data: Dict[str, Any], append_csv: bool = False) -> None:
    with DB_LOCK:
        db_key = os.path.abspath(primary_path)
        saved_to_disk = False
        for candidate_path in (primary_path, fallback_path):
            try:
                _atomic_write_json(candidate_path, data)
                ap = os.path.abspath(candidate_path)
                st = os.stat(ap)
                _DB_CACHE[ap] = (st.st_mtime_ns, st.st_size, data)
                saved_to_disk = True
                break
            except (OSError, PermissionError):
                continue

        if saved_to_disk:
            _IN_MEMORY_FALLBACK.pop(db_key, None)
        else:
            _IN_MEMORY_FALLBACK[db_key] = data
            print("Warning: Read-only/unwritable filesystem; snapshot cached in memory only.")

        if append_csv:
            try:
                now_utc = _parse_iso_utc(data.get("last_updated_utc")) or datetime.now(timezone.utc)
                append_to_csv_archive(data.get("airports", {}), now_utc)
            except Exception as e:
                print(f"Warning: Failed to append to CSV archive: {e}")


def _load_db_from_paths(primary_path: str, fallback_path: str) -> Optional[Dict[str, Any]]:
    with DB_LOCK:
        candidates: List[Tuple[datetime, int, Dict[str, Any]]] = []
        seen_paths = set()
        for candidate_path in (primary_path, fallback_path):
            ap = os.path.abspath(candidate_path)
            if ap in seen_paths or not os.path.isfile(ap):
                continue
            seen_paths.add(ap)
            try:
                st = os.stat(ap)
                cached = _DB_CACHE.get(ap)
                if cached and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
                    obj = cached[2]
                else:
                    with open(ap, "r", encoding="utf-8") as f:
                        obj = json.load(f)
                    if isinstance(obj, dict) and "airports" in obj:
                        _DB_CACHE[ap] = (st.st_mtime_ns, st.st_size, obj)
                if isinstance(obj, dict) and "airports" in obj:
                    dt = _parse_iso_utc(obj.get("last_updated_utc")) or datetime.min.replace(tzinfo=timezone.utc)
                    arch_len = len(obj.get("metar_taf_archive", []))
                    candidates.append((dt, arch_len, obj))
            except Exception:
                continue

        db_key = os.path.abspath(primary_path)
        mem_obj = _IN_MEMORY_FALLBACK.get(db_key)
        if isinstance(mem_obj, dict) and "airports" in mem_obj:
            dt = _parse_iso_utc(mem_obj.get("last_updated_utc")) or datetime.min.replace(tzinfo=timezone.utc)
            arch_len = len(mem_obj.get("metar_taf_archive", []))
            candidates.append((dt, arch_len, mem_obj))

        if not candidates:
            return None
        candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
        return candidates[0][2]


def save_database(data: Dict[str, Any]) -> None:
    """Atomically writes snapshot to aerocast_db.json (or /tmp fallback on read-only FS) and updates cache + CSV."""
    _save_db_to_paths(DB_FILE, _get_fallback_db_path(), data, append_csv=True)


def load_database() -> Optional[Dict[str, Any]]:
    """Reads the newest valid domestic snapshot using (path, mtime_ns, size) cache under DB_LOCK."""
    return _load_db_from_paths(DB_FILE, _get_fallback_db_path())


def save_intl_database(data: Dict[str, Any]) -> None:
    """Atomically writes international snapshot to aerocast_intl_db.json (or /tmp fallback) without polluting domestic CSV."""
    _save_db_to_paths(INTL_DB_FILE, _get_fallback_intl_db_path(), data, append_csv=False)


def load_intl_database() -> Optional[Dict[str, Any]]:
    """Reads the newest valid international snapshot using (path, mtime_ns, size) cache under DB_LOCK."""
    return _load_db_from_paths(INTL_DB_FILE, _get_fallback_intl_db_path())


def export_fleet_csv(db_snapshot: Dict[str, Any]) -> str:
    """Exports full 26-airport status to a readable CSV string (ready for Google Sheets/Excel)."""
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ICAO", "Airport Name", "Active Runway", "Zulu Time", "Wind Dir", "Wind Spd (KT)",
        "Gust (KT)", "Visibility (m)", "Weather Phenomena", "Low Vis Alert (<5000m)", "Low Vis Cause",
        "Headwind (KT)", "Crosswind (KT)", "Crosswind Dir", "Max Crosswind (KT)",
        "Model PoP (%)", "CAPE (J/kg)", "Condition Status", "TAF Deficit Alert", "Updated UTC"
    ])

    airports = db_snapshot.get("airports", {})
    updated = db_snapshot.get("last_updated_utc", "")
    for icao, data in airports.items():
        m = data.get("latest_metar", {})
        v = data.get("tactical_runway_vector", {})
        d = data.get("discrepancy", {})
        s = data.get("model_sounding", {})
        writer.writerow([
            icao,
            data.get("name", ""),
            v.get("active_runway_ident", data.get("rwy_ident", data.get("rwy", ""))),
            m.get("timestamp_zulu", ""),
            v.get("wind_dir", m.get("wind_dir", "")),
            m.get("wind_speed_kt", ""),
            m.get("wind_gust_kt", 0),
            m.get("visibility_m", ""),
            ", ".join(m.get("weather_tokens", m.get("rain_phenomena", []) + m.get("mist_phenomena", []))),
            "ALERT" if m.get("has_reduced_vis") else "NORMAL",
            m.get("reduced_vis_cause", ""),
            v.get("headwind_kt", ""),
            v.get("crosswind_kt", ""),
            v.get("crosswind_dir", ""),
            v.get("max_crosswind_kt", ""),
            v.get("pop_percent", ""),
            s.get("cape", ""),
            v.get("intensity", ""),
            "DEFICIT" if d.get("rain_discrepancy") else "NORMAL",
            updated
        ])
    return output.getvalue()
