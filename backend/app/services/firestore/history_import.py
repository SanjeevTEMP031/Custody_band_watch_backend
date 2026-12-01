"""Incremental import of verified GPS fixes from Firestore history collections."""

import sqlite3
import time
from datetime import datetime, timezone
from typing import Dict, Any, Optional
from google.cloud import firestore as cloud_firestore
from ...utils.logger import app_logger
from .common import (
    LOG_LOCATION_TYPES,
    _first_present,
    fix_event_timestamp,
    parse_iso_timestamp,
    normalize_iso_timestamp,
    valid_coordinate_pair,
    is_gps_valid_flag,
    normalize_verified_gps_fix,
)
from ._core import _core


class HistoryImportMixin:
    """Incremental import of verified GPS fixes from Firestore history collections."""

    @staticmethod
    def _looks_like_watch_frame(raw: Any) -> bool:
        if not isinstance(raw, str):
            return False
        frame = raw.strip()
        return frame.startswith("[") and frame.endswith("]") and "*" in frame

    @staticmethod
    def _matches_raw_watch_gps_fix(device_id: str, fix: Dict[str, Any]) -> bool:
        raw = fix.get("raw")
        if not isinstance(raw, str):
            return False
        frame = raw.strip()
        if not frame.startswith("[") or not frame.endswith("]"):
            return False

        try:
            maker, frame_device_id, length_hex, payload = frame[1:-1].split("*", 3)
            if frame_device_id != device_id or int(length_hex, 16) != len(payload.encode("latin-1")):
                return False
            fields = payload.split(",")
            if (
                not maker
                or len(fields) < 8
                or fields[0].strip().upper() not in {"UD", "CRUD"}
                or fields[3].strip().upper() != "A"
            ):
                return False

            latitude = float(fields[4].strip())
            longitude = float(fields[6].strip())
            if fields[5].strip().upper() == "S":
                latitude = -abs(latitude)
            if fields[7].strip().upper() == "W":
                longitude = -abs(longitude)
            raw_position = valid_coordinate_pair(latitude, longitude)
            stored_position = valid_coordinate_pair(
                fix.get("latitude", fix.get("lat")),
                fix.get("longitude", fix.get("lon", fix.get("lng")))
            )
            if raw_position is None or stored_position is None:
                return False
            if tuple(round(value, 6) for value in raw_position) != tuple(
                round(value, 6) for value in stored_position
            ):
                return False

            raw_time = datetime.strptime(
                f"{fields[1].strip()}{fields[2].strip()}", "%y%m%d%H%M%S"
            ).replace(tzinfo=timezone.utc)
            stored_time = parse_iso_timestamp(fix_event_timestamp(fix))
            return stored_time is not None and abs((raw_time - stored_time).total_seconds()) <= 1
        except (IndexError, TypeError, ValueError, UnicodeEncodeError):
            return False

    @staticmethod
    def _normalize_verified_fix(
        device_id: str, fix: Any
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(fix, dict):
            return None

        # Explicit gps_fix false rejects the fix even if other flags are set.
        if fix.get("gps_fix") is False:
            return None

        gps_source = fix.get("gps_source") or fix.get("source")
        has_fix_flag = any(
            is_gps_valid_flag(fix.get(flag))
            for flag in ("gps_valid", "gps_fix", "gps_locked")
        )
        latitude = fix.get("latitude", fix.get("lat"))
        longitude = fix.get("longitude", fix.get("lon", fix.get("lng")))
        timestamp = fix_event_timestamp(fix)

        if not gps_source:
            if _core().FirestoreService._matches_raw_watch_gps_fix(device_id, fix):
                gps_source = "watch_frame"
            elif _core().FirestoreService._looks_like_watch_frame(fix.get("raw")):
                # Frame-shaped raw that failed validation must not be promoted.
                return None
            elif (
                has_fix_flag
                and valid_coordinate_pair(latitude, longitude) is not None
                and normalize_iso_timestamp(timestamp)
            ):
                # Writer-shaped docs without gps_source are trusted as watch_tcp.
                gps_source = "watch_tcp"

        verified_fix = normalize_verified_gps_fix(
            has_fix_flag,
            latitude,
            longitude,
            timestamp,
            gps_source,
            max_age_seconds=None
        )
        if verified_fix is None:
            return None

        latitude, longitude, timestamp, gps_source = verified_fix
        return {
            "device_id": device_id,
            "timestamp": timestamp,
            "gps_valid": True,
            "gps_fix": True,
            "gps_locked": True,
            "gps_status": "GPS Locked",
            "gps_source": gps_source,
            "latitude": latitude,
            "longitude": longitude,
            "maps_url": f"https://maps.google.com/?q={latitude:.6f},{longitude:.6f}"
        }

    @staticmethod
    def _history_record_event_time(record: Dict[str, Any]) -> Optional[datetime]:
        return parse_iso_timestamp(fix_event_timestamp(record))

    def _sync_firestore_telemetry_history(
        self, device_id: str, limit: int, min_interval_seconds: Optional[float] = None
    ) -> None:
        """Incrementally import verified fixes from history, telemetry, and logs."""
        sync_interval = (
            self.HISTORY_SYNC_INTERVAL_SECONDS
            if min_interval_seconds is None else float(min_interval_seconds)
        )
        if not _core().is_firebase_active():
            return

        if str(device_id).startswith("TEST_") or str(device_id).startswith("test_"):
            return

        conn = sqlite3.connect(str(_core().LOCAL_DB))
        has_any_devices = bool(conn.execute("SELECT 1 FROM devices LIMIT 1").fetchone())
        conn.close()
        if has_any_devices and not self._get_local_device(device_id):
            return

        with self._firestore_history_sync_lock:
            try:
                db = _core().get_firestore_client()
                if not db:
                    return

                history_sources = (
                    (
                        device_id,
                        "device_history",
                        db.collection("devices").document(device_id).collection("history"),
                        False
                    ),
                    (
                        f"{device_id}::telemetry",
                        "telemetry",
                        db.collection("telemetry"),
                        True
                    ),
                    (
                        f"{device_id}::logs",
                        "logs",
                        db.collection("logs"),
                        True
                    ),
                )
                for sync_id, source_name, collection_ref, is_global in history_sources:
                    now = time.time()
                    if time.monotonic() < self._history_firestore_retry_at.get(
                        sync_id, 0.0
                    ):
                        continue

                    conn = sqlite3.connect(str(_core().LOCAL_DB))
                    try:
                        state = conn.execute(
                            """
                            SELECT watermark, watermark_kind, checked_at
                            FROM firestore_history_sync WHERE device_id = ?
                            """,
                            (sync_id,)
                        ).fetchone()
                    finally:
                        conn.close()

                    if state and (now - state[2] < sync_interval):
                        continue

                    watermark, watermark_kind = (
                        (state[0], state[1]) if state else (None, None)
                    )
                    try:
                        query = collection_ref
                        if is_global:
                            query = query.where("device_id", "==", device_id)

                        if is_global:
                            watermark_prefix = (
                                "logs_received_at"
                                if source_name == "logs"
                                else "telemetry_timestamp"
                            )
                            if source_name in {"logs", "telemetry"}:
                                if watermark is not None and not (
                                    watermark_kind or ""
                                ).startswith(watermark_prefix):
                                    watermark = None
                                    watermark_kind = None

                                watermark_field = (
                                    "received_at" if source_name == "logs" else "timestamp"
                                )
                                if watermark is None:
                                    query = query.order_by(
                                        watermark_field,
                                        direction=cloud_firestore.Query.DESCENDING
                                    ).limit(min(max(limit * 2, 50), 100))
                                else:
                                    query_value = (
                                        parse_iso_timestamp(watermark)
                                        if (watermark_kind or "").endswith("_datetime")
                                        else watermark
                                    )
                                    query = query.where(
                                        watermark_field, ">", query_value
                                    ).order_by(
                                        watermark_field,
                                        direction=cloud_firestore.Query.ASCENDING
                                    ).limit(100)

                                snapshots = list(query.stream(timeout=10.0))
                            else:
                                snapshots = list(query.stream(timeout=10.0))
                                timestamped = [
                                    (snapshot, self._history_record_event_time(
                                        snapshot.to_dict() or {}
                                    ))
                                    for snapshot in snapshots
                                ]
                                timestamped = [
                                    (snapshot, timestamp)
                                    for snapshot, timestamp in timestamped
                                    if timestamp is not None
                                ]
                                watermark_time = parse_iso_timestamp(watermark)
                                if watermark is not None and watermark_time is None:
                                    app_logger.warning(
                                        "Invalid Firestore history watermark; restarting sync "
                                        "device=%s collection=%s",
                                        device_id,
                                        source_name
                                    )
                                    watermark = None
                                    watermark_kind = None
                                if watermark is None:
                                    timestamped.sort(
                                        key=lambda item: (
                                            item[1],
                                            parse_iso_timestamp(
                                                (item[0].to_dict() or {}).get("received_at")
                                            )
                                            or datetime.min.replace(tzinfo=timezone.utc),
                                        ),
                                        reverse=True,
                                    )
                                else:
                                    timestamped = [
                                        item for item in timestamped
                                        if item[1] > watermark_time
                                    ]
                                    timestamped.sort(
                                        key=lambda item: (
                                            item[1],
                                            parse_iso_timestamp(
                                                (item[0].to_dict() or {}).get("received_at")
                                            )
                                            or datetime.min.replace(tzinfo=timezone.utc),
                                        )
                                    )
                                    timestamped = timestamped[:max(limit, 500)]
                                snapshots = [snapshot for snapshot, _ in timestamped]
                        elif watermark is None:
                            snapshots = list(
                                query.order_by(
                                    "timestamp",
                                    direction=cloud_firestore.Query.DESCENDING
                                ).limit(max(limit, 500)).stream(timeout=10.0)
                            )
                        else:
                            query_value = (
                                parse_iso_timestamp(watermark)
                                if watermark_kind == "datetime"
                                else watermark
                            )
                            snapshots = list(
                                query.where("timestamp", ">", query_value)
                                .order_by(
                                    "timestamp",
                                    direction=cloud_firestore.Query.ASCENDING
                                )
                                .limit(max(limit, 500))
                                .stream(timeout=10.0)
                            )

                        records = []
                        skipped_count = 0
                        for snapshot in snapshots:
                            record = snapshot.to_dict() or {}
                            if source_name == "logs" and str(
                                record.get("type") or ""
                            ).strip().lower() not in LOG_LOCATION_TYPES:
                                skipped_count += 1
                                continue
                            verified_fix = self._normalize_verified_fix(device_id, record)
                            if verified_fix is None:
                                skipped_count += 1
                                continue
                            timestamp = verified_fix["timestamp"]
                            latitude = verified_fix["latitude"]
                            longitude = verified_fix["longitude"]
                            battery = _first_present(
                                record.get("battery"),
                                record.get("battery_percent"),
                            )
                            records.append((
                                record.get("device_id") or device_id,
                                timestamp,
                                normalize_iso_timestamp(record.get("received_at")),
                                1,
                                latitude,
                                longitude,
                                float(record.get("speed_kmh") or record.get("speed") or 0.0),
                                battery,
                                record.get("steps"),
                                verified_fix["maps_url"],
                                float(
                                    record.get("heading")
                                    or record.get("bearing")
                                    or record.get("direction_deg")
                                    or 0.0
                                ),
                                float(
                                    record.get("bearing")
                                    or record.get("heading")
                                    or record.get("direction_deg")
                                    or 0.0
                                ),
                                float(
                                    record.get("course")
                                    or record.get("heading")
                                    or record.get("direction_deg")
                                    or 0.0
                                ),
                                int(bool(record.get("is_charging") or record.get("charging"))),
                                int(bool(record.get("charging") or record.get("is_charging"))),
                                verified_fix["gps_source"],
                                snapshot.id
                            ))

                        if watermark is None:
                            records.sort(
                                key=lambda record: parse_iso_timestamp(record[1])
                                or datetime.min.replace(tzinfo=timezone.utc),
                                reverse=True
                            )
                            records = records[:max(limit, 500)]

                        next_watermark = watermark
                        next_kind = watermark_kind
                        if snapshots:
                            watermark_snapshot = snapshots[0] if watermark is None else snapshots[-1]
                            raw_record = watermark_snapshot.to_dict() or {}
                            if source_name == "logs":
                                raw_timestamp = raw_record.get("received_at")
                            elif source_name == "telemetry":
                                raw_timestamp = raw_record.get("timestamp")
                            else:
                                raw_timestamp = fix_event_timestamp(raw_record)
                            if raw_timestamp is None:
                                raw_timestamp = raw_record.get("timestamp")

                            if source_name in {"logs", "telemetry"}:
                                watermark_prefix = (
                                    "logs_received_at"
                                    if source_name == "logs"
                                    else "telemetry_timestamp"
                                )
                                if isinstance(raw_timestamp, datetime):
                                    next_kind = f"{watermark_prefix}_datetime"
                                    next_watermark = raw_timestamp.isoformat()
                                elif raw_timestamp is not None:
                                    next_kind = f"{watermark_prefix}_string"
                                    next_watermark = str(raw_timestamp)
                            else:
                                if isinstance(raw_timestamp, datetime):
                                    next_kind = "datetime"
                                    next_watermark = raw_timestamp.isoformat()
                                elif raw_timestamp is not None:
                                    next_kind = "string"
                                    next_watermark = str(raw_timestamp)

                        conn = sqlite3.connect(str(_core().LOCAL_DB))
                        try:
                            cursor = conn.executemany(
                                """
                                INSERT OR IGNORE INTO telemetry (
                                    device_id, timestamp, received_at, gps_valid, latitude, longitude,
                                    speed_kmh, battery, steps, maps_url, heading, bearing, course,
                                    is_charging, charging, gps_source, firestore_document_id
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                records
                            )
                            inserted_count = cursor.rowcount
                            conn.execute(
                                """
                                INSERT INTO firestore_history_sync (
                                    device_id, watermark, watermark_kind, checked_at
                                ) VALUES (?, ?, ?, ?)
                                ON CONFLICT(device_id) DO UPDATE SET
                                    watermark = excluded.watermark,
                                    watermark_kind = excluded.watermark_kind,
                                    checked_at = excluded.checked_at
                                """,
                                (sync_id, next_watermark, next_kind, now)
                            )
                            conn.commit()
                        finally:
                            conn.close()
                        self._history_firestore_retry_at.pop(sync_id, None)
                        self._history_firestore_failures.pop(sync_id, None)
                        app_logger.info(
                            "Firestore GPS history sync succeeded device=%s collection=%s "
                            "scanned=%d verified=%d skipped=%d inserted=%d",
                            device_id,
                            source_name,
                            len(snapshots),
                            len(records),
                            skipped_count,
                            inserted_count
                        )
                        if inserted_count > 0:
                            try:
                                from ..journey_service import journey_service
                                journey_service.process_unassigned_telemetry(device_id)
                            except Exception as exc:
                                app_logger.debug(f"[JOURNEY] Post-sync journey processing error: {exc}")
                    except Exception as e:
                        err_str = str(e)
                        is_index_error = "The query requires an index" in err_str or "requires an index" in err_str or "FailedPrecondition" in type(e).__name__
                        is_quota_error = "Quota exceeded" in err_str or "RESOURCE_EXHAUSTED" in err_str or "ResourceExhausted" in type(e).__name__
                        failures = self._history_firestore_failures.get(sync_id, 0) + 1
                        self._history_firestore_failures[sync_id] = failures
                        if is_index_error:
                            retry_delay = 600
                            app_logger.warning(
                                "Firestore query for %s (%s) requires an index. "
                                "Deploy firestore.indexes.json to enable this collection. Details: %s",
                                device_id, source_name, e
                            )
                        elif is_quota_error:
                            retry_delay = self.FIRESTORE_READ_RETRY_MAX_SECONDS
                            app_logger.warning(
                                "Firestore GPS history sync quota deferred device=%s collection=%s retry_seconds=%d",
                                device_id,
                                source_name,
                                retry_delay
                            )
                        else:
                            retry_delay = min(
                                self.FIRESTORE_READ_RETRY_BASE_SECONDS *
                                (2 ** min(failures - 1, 6)),
                                self.FIRESTORE_READ_RETRY_MAX_SECONDS
                            )
                            app_logger.error(
                                "Firestore GPS history sync failed device=%s collection=%s "
                                "retry_seconds=%d: %s",
                                device_id,
                                source_name,
                                retry_delay,
                                e
                            )
                        self._history_firestore_retry_at[sync_id] = (
                            time.monotonic() + retry_delay
                        )
                        conn = sqlite3.connect(str(_core().LOCAL_DB))
                        try:
                            conn.execute(
                                """
                                INSERT INTO firestore_history_sync (
                                    device_id, checked_at
                                ) VALUES (?, ?)
                                ON CONFLICT(device_id) DO UPDATE SET
                                    checked_at = excluded.checked_at
                                """,
                                (sync_id, now)
                            )
                            conn.commit()
                        finally:
                            conn.close()
            except Exception as e:
                app_logger.error(
                    "Firestore telemetry history sync setup failed for %s: %s",
                    device_id,
                    e
                )
