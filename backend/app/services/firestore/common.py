"""Shared GPS/timestamp helpers and constants for the Firestore/SQLite data layer."""

import math
import time
from datetime import datetime, timezone
from typing import Dict, Any, Optional, Tuple
from ...utils.datetime_utils import parse_to_utc_datetime


TRUSTED_GPS_SOURCES = frozenset({
    "watch_frame",
    "watch_tcp",
    "watch_udp",
    "gps_ingest_api"
})


LOG_LOCATION_TYPES = frozenset({
    "location",
    "location_on_demand",
    "sos_alarm"
})


GPS_FIX_MAX_AGE_SECONDS = 900


MAX_FIRESTORE_TELEMETRY_OUTBOX_RECORDS = 50000


FIRESTORE_OUTBOX_BATCH_SIZE = 4


FIRESTORE_RETRY_BASE_SECONDS = 2


FIRESTORE_RETRY_MAX_SECONDS = 300


def _first_present(*values: Any) -> Any:
    for value in values:
        if value is not None:
            return value
    return None


def _battery_fields(value: Any) -> Dict[str, Any]:
    return {
        "battery": value,
        "batteryLevel": value,
        "battery_level": value,
        "battery_pct": value,
        "battery_percent": value,
        "battery_percentage": value,
        "charge": value,
    }


def fix_event_timestamp(fix: Dict[str, Any]) -> Any:
    """Prefer gps_time, then other known fix-time fields from writer or backend docs."""
    return _first_present(
        fix.get("gps_time"),
        fix.get("timestamp"),
        fix.get("at"),
        fix.get("location_time"),
        fix.get("last_valid_gps_time"),
        fix.get("received_at"),
    )


def _json_default(value: Any):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError("Unsupported Firestore outbox value: {}".format(type(value).__name__))


def parse_iso_timestamp(value: Any) -> Optional[datetime]:
    return parse_to_utc_datetime(value)


def normalize_iso_timestamp(value: Any) -> Optional[str]:
    parsed = parse_iso_timestamp(value)
    return parsed.isoformat() if parsed else None


def is_newer_timestamp(incoming: Any, existing: Any, allow_equal: bool = False) -> bool:
    incoming_dt = parse_iso_timestamp(incoming)
    if incoming_dt is None:
        return False
    existing_dt = parse_iso_timestamp(existing)
    if existing_dt is None:
        return True
    return incoming_dt >= existing_dt if allow_equal else incoming_dt > existing_dt


def valid_coordinate_pair(latitude: Any, longitude: Any) -> Optional[Tuple[float, float]]:
    try:
        lat = float(latitude)
        lon = float(longitude)
    except (TypeError, ValueError, OverflowError):
        return None
    if (
        not math.isfinite(lat)
        or not math.isfinite(lon)
        or not -90.0 <= lat <= 90.0
        or not -180.0 <= lon <= 180.0
        or (lat == 0.0 and lon == 0.0)
    ):
        return None
    return lat, lon


def is_gps_valid_flag(value: Any) -> bool:
    return value is True or (type(value) is int and value == 1)


def normalize_verified_gps_fix(
    gps_valid: Any,
    latitude: Any,
    longitude: Any,
    timestamp: Any,
    gps_source: Any,
    *,
    max_age_seconds: Optional[int] = GPS_FIX_MAX_AGE_SECONDS
) -> Optional[Tuple[float, float, str, str]]:
    source = str(gps_source or "").strip().lower()
    position = valid_coordinate_pair(latitude, longitude)
    normalized_time = normalize_iso_timestamp(timestamp)
    fix_time = parse_iso_timestamp(normalized_time)
    if (
        not is_gps_valid_flag(gps_valid)
        or source not in TRUSTED_GPS_SOURCES
        or position is None
        or fix_time is None
    ):
        return None

    age_seconds = (datetime.now(timezone.utc) - fix_time).total_seconds()
    if age_seconds < -15.0 or (
        max_age_seconds is not None and age_seconds > max_age_seconds
    ):
        return None

    return round(position[0], 6), round(position[1], 6), normalized_time, source
