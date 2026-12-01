"""Read-side location queries: latest valid fix, last known location, history."""

import sqlite3
import time
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
from .common import (
    GPS_FIX_MAX_AGE_SECONDS,
    fix_event_timestamp,
    parse_iso_timestamp,
    normalize_iso_timestamp,
    is_newer_timestamp,
    valid_coordinate_pair,
)
from ._core import _core


class LocationQueryMixin:
    """Read-side location queries: latest valid fix, last known location, history."""

    def get_latest_valid_telemetry(self, device_id: str) -> Optional[Dict[str, Any]]:
        """Returns the newest valid local GPS fix by event time."""
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                """
                SELECT * FROM telemetry
                WHERE device_id = ?
                  AND gps_valid = 1
                  AND gps_source IN ('watch_frame', 'watch_tcp', 'watch_udp', 'gps_ingest_api')
                  AND latitude BETWEEN -90 AND 90
                  AND longitude BETWEEN -180 AND 180
                  AND NOT (latitude = 0 AND longitude = 0)
                  AND julianday(timestamp) IS NOT NULL
                  AND julianday(timestamp) <= julianday('now')
                ORDER BY julianday(timestamp) DESC, id DESC
                LIMIT 1
                """,
                (device_id,)
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def get_latest_valid_location(
        self,
        device_id: str,
        device_data: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """Chooses the newest valid location from the device snapshot and SQLite history."""
        device_data = device_data or {}
        location: Optional[Dict[str, Any]] = None
        for index, candidate in enumerate(
            self._device_location_candidates(device_data)
        ):
            verified_fix = self._normalize_verified_fix(device_id, candidate)
            if verified_fix is None:
                continue
            if location is None or is_newer_timestamp(
                verified_fix["timestamp"], location.get("timestamp")
            ):
                location = {
                    **verified_fix,
                    **self._location_telemetry_fields(candidate),
                    "maps_url": (
                        device_data.get("maps_url")
                        if index == 0 and device_data.get("maps_url")
                        else verified_fix.get("maps_url")
                    ),
                    "is_newer": index > 0,
                }

        telemetry = self.get_latest_valid_telemetry(device_id)
        telemetry_time = telemetry.get("timestamp") if telemetry else None
        telemetry_matches_current_time = (
            telemetry is not None
            and parse_iso_timestamp(telemetry_time) is not None
            and parse_iso_timestamp(telemetry_time) == parse_iso_timestamp(
                location.get("timestamp") if location else None
            )
        )
        if telemetry and (
            location is None
            or is_newer_timestamp(telemetry_time, location.get("timestamp"))
            or (
                telemetry_matches_current_time
                and not location.get("gps_source")
                and bool(telemetry.get("gps_source"))
            )
        ):
            location = {
                "latitude": telemetry["latitude"],
                "longitude": telemetry["longitude"],
                "timestamp": telemetry_time,
                **self._location_telemetry_fields(telemetry),
                "maps_url": telemetry.get("maps_url"),
                "gps_source": telemetry.get("gps_source"),
                "is_newer": True
            }

        if location is not None:
            fix_time = parse_iso_timestamp(location.get("timestamp"))
            is_stale = (
                fix_time is not None
                and (datetime.now(timezone.utc) - fix_time).total_seconds()
                > GPS_FIX_MAX_AGE_SECONDS
            )
            location["gps_status"] = "Location Stale" if is_stale else "GPS Locked"
            location["gps_valid"] = not is_stale
            location["gps_fix"] = not is_stale
            location["gps_locked"] = not is_stale
        return location

    def get_last_known_location(
        self, device_data: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """Return a timestamped, clearly non-current position from the device snapshot."""
        device_data = device_data or {}
        device_id = str(device_data.get("device_id") or "")
        candidates = self._device_location_candidates(device_data)
        telemetry = self.get_latest_valid_telemetry(device_id)
        if telemetry is not None:
            candidates.append(telemetry)
        now = datetime.now(timezone.utc)
        known_locations = []

        for candidate in candidates:
            if not isinstance(candidate, dict):
                continue
            position = valid_coordinate_pair(
                candidate.get("latitude", candidate.get("lat")),
                candidate.get("longitude", candidate.get("lon", candidate.get("lng")))
            )
            timestamp = normalize_iso_timestamp(fix_event_timestamp(candidate))
            fix_time = parse_iso_timestamp(timestamp)
            if position is None or fix_time is None or fix_time > now:
                continue

            verified_fix = self._normalize_verified_fix(device_id, candidate)
            if verified_fix:
                timestamp = verified_fix["timestamp"]
                fix_time = parse_iso_timestamp(timestamp)
                latitude, longitude = verified_fix["latitude"], verified_fix["longitude"]
            else:
                latitude, longitude = position

            age_seconds = (now - fix_time).total_seconds()
            telemetry_fields = self._location_telemetry_fields(candidate)
            known_locations.append((
                fix_time,
                bool(verified_fix),
                {
                    "latitude": round(latitude, 6),
                    "longitude": round(longitude, 6),
                    "timestamp": timestamp,
                    "age_seconds": max(0, int(age_seconds)),
                    "accuracy_m": telemetry_fields["accuracy_m"],
                    "speed": telemetry_fields["speed"],
                    "speed_kmh": telemetry_fields["speed_kmh"],
                    "heading": telemetry_fields["heading"],
                    "bearing": telemetry_fields["bearing"],
                    "coordinate_source": "last_known",
                    "received_at": normalize_iso_timestamp(candidate.get("received_at")),
                    "maps_url": f"https://maps.google.com/?q={latitude:.6f},{longitude:.6f}",
                    "gps_source": (
                        verified_fix.get("gps_source")
                        if verified_fix
                        else candidate.get("gps_source") or candidate.get("source")
                    ),
                    "label": "Last known",
                    "is_current": False,
                    "is_stale": age_seconds > GPS_FIX_MAX_AGE_SECONDS,
                    "verified": bool(verified_fix)
                }
            ))

        if not known_locations:
            return None
        return max(known_locations, key=lambda item: (item[0], item[1]))[2]

    def get_telemetry_history(
        self,
        device_id: str,
        limit: int = 50,
        before_timestamp: Optional[str] = None,
        after_timestamp: Optional[str] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        journey_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        self._sync_firestore_telemetry_history(device_id, limit)
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        try:
            conditions = [
                "device_id = ?",
                "gps_valid = 1",
                "gps_source IN ('watch_frame', 'watch_tcp', 'watch_udp', 'gps_ingest_api')",
                "latitude BETWEEN -90 AND 90",
                "longitude BETWEEN -180 AND 180",
                "NOT (latitude = 0 AND longitude = 0)",
                "julianday(timestamp) IS NOT NULL",
                "julianday(timestamp) <= julianday('now')",
            ]
            params: List[Any] = [device_id]

            if isinstance(before_timestamp, str) and before_timestamp.strip():
                conditions.append("julianday(timestamp) < julianday(?)")
                params.append(before_timestamp.strip())
            if isinstance(after_timestamp, str) and after_timestamp.strip():
                conditions.append("julianday(timestamp) > julianday(?)")
                params.append(after_timestamp.strip())
            if isinstance(start_time, str) and start_time.strip():
                conditions.append("julianday(timestamp) >= julianday(?)")
                params.append(start_time.strip())
            if isinstance(end_time, str) and end_time.strip():
                conditions.append("julianday(timestamp) <= julianday(?)")
                params.append(end_time.strip())
            if isinstance(journey_id, str) and journey_id.strip():
                conditions.append("journey_id = ?")
                params.append(journey_id.strip())

            limit_int = int(limit) if isinstance(limit, (int, float, str)) and str(limit).isdigit() else 50
            sql = f"""
                SELECT * FROM telemetry
                WHERE {' AND '.join(conditions)}
                ORDER BY julianday(timestamp) DESC, id DESC
                LIMIT ?
            """
            params.append(limit_int)

            rows = conn.execute(sql, params).fetchall()
            records = [dict(row) for row in rows]
        finally:
            conn.close()

        unique_records = []
        seen = set()
        for record in records:
            timestamp = normalize_iso_timestamp(record.get("timestamp"))
            position = valid_coordinate_pair(
                record.get("latitude", record.get("lat")),
                record.get("longitude", record.get("lon", record.get("lng")))
            )
            key = (timestamp, position)
            if key in seen:
                continue
            seen.add(key)
            record.setdefault("heading", record.get("bearing", 0.0))
            record.setdefault("bearing", record.get("heading", 0.0))
            record.setdefault("direction_deg", record.get("heading", 0.0))
            record.setdefault("speed", record.get("speed_kmh", 0.0))
            unique_records.append(record)

        unique_records.sort(
            key=lambda record: (
                parse_iso_timestamp(
                    record.get("gps_time") or record.get("timestamp")
                )
                or datetime.min.replace(tzinfo=timezone.utc),
                parse_iso_timestamp(record.get("received_at"))
                or datetime.min.replace(tzinfo=timezone.utc),
            ),
            reverse=True
        )
        return unique_records[:limit]
