"""Telemetry persistence, Firestore outbox delivery and the background sync worker."""

import hashlib
import json
import sqlite3
import threading
import time
from typing import Dict, Any, List, Optional
from ...utils.logger import app_logger
from ...utils.datetime_utils import current_iso_timestamp
from .common import (
    MAX_FIRESTORE_TELEMETRY_OUTBOX_RECORDS,
    FIRESTORE_OUTBOX_BATCH_SIZE,
    FIRESTORE_RETRY_BASE_SECONDS,
    FIRESTORE_RETRY_MAX_SECONDS,
    _battery_fields,
    _json_default,
    normalize_iso_timestamp,
    normalize_verified_gps_fix,
)
from ._core import _core


class TelemetryOutboxMixin:
    """Telemetry persistence, Firestore outbox delivery and the background sync worker."""

    def save_telemetry(
        self, data: Dict[str, Any], wait_for_firestore: bool = False
    ) -> bool:
        """
        Persist verified watch telemetry locally and enqueue idempotent Firestore writes.
        """
        dev_id = str(data["device_id"])
        verified_fix = normalize_verified_gps_fix(
            data.get("gps_valid"),
            data.get("latitude"),
            data.get("longitude"),
            data.get("timestamp"),
            data.get("gps_source"),
            max_age_seconds=None
        )
        if verified_fix is None:
            app_logger.info(
                "GPS telemetry not persisted device=%s reason=unverified_fix",
                dev_id
            )
            return False
        lat, lon, gps_time, gps_source = verified_fix
        is_gps_valid = True
        is_current = normalize_verified_gps_fix(
            data.get("gps_valid"),
            lat,
            lon,
            gps_time,
            gps_source
        ) is not None
        speed_val = data.get("speed_kmh") if data.get("speed_kmh") is not None else data.get("speed")
        bearing_val = (
            data.get("heading")
            if data.get("heading") is not None
            else (data.get("bearing") if data.get("bearing") is not None else data.get("course"))
        )
        batt_val = data.get("battery")
        steps_val = data.get("steps")
        received_at = normalize_iso_timestamp(data.get("received_at")) or current_iso_timestamp()
        history_document_id = hashlib.sha256(
            f"{dev_id}|{gps_time}|{lat:.6f}|{lon:.6f}|{gps_source}".encode("utf-8")
        ).hexdigest()
        maps_url = f"https://maps.google.com/?q={lat:.6f},{lon:.6f}"
        gps_status = "GPS Locked" if is_current else "Location Stale"
        telemetry_record_data = {
            **data,
            "timestamp": gps_time,
            "received_at": received_at,
            "gps_valid": True,
            "gps_fix": True,
            "gps_locked": True,
            "gps_current": is_current,
            "gps_status": gps_status,
            "gps_source": gps_source,
            "latitude": lat,
            "longitude": lon,
            "maps_url": maps_url,
        }
        heading = float(bearing_val or 0.0)
        speed = float(speed_val or 0.0)
        firestore_record: Dict[str, Any] = {
            **telemetry_record_data,
            "heading": heading,
            "bearing": heading,
            "course": heading,
            "direction_deg": heading,
            "direction": heading,
            "speed": speed,
            "speed_kmh": speed,
        }
        if batt_val is not None:
            firestore_record["battery"] = batt_val
            firestore_record["battery_percent"] = batt_val

        device_update: Dict[str, Any] = {
            "heading": heading,
            "bearing": heading,
            "course": heading,
            "direction": heading,
            "direction_deg": heading,
            "angle": heading,
            "rotation": heading,
            "speed": speed,
            "speed_kmh": speed,
            "status": "ONLINE",
            "last_seen": received_at,
            "gps_valid": is_current,
            "gps_fix": is_current,
            "gps_locked": is_current,
            "gps_status": gps_status,
        }
        if batt_val is not None:
            device_update.update(_battery_fields(batt_val))
        if steps_val is not None:
            device_update["steps"] = steps_val
        if data.get("is_charging") is not None or data.get("charging") is not None:
            charging = bool(data.get("is_charging") or data.get("charging"))
            device_update.update({
                "is_charging": charging,
                "charging": charging,
                "charge_status": "charging" if charging else "discharging",
            })
        if is_current:
            device_update.update({
                "gps_source": gps_source,
                "last_fix": {
                    "at": gps_time,
                    "lat": lat,
                    "lon": lon,
                    "gps_source": gps_source,
                    "gps_valid": True,
                },
                "last_latitude": lat,
                "last_longitude": lon,
                "lat": lat,
                "lon": lon,
                "latitude": lat,
                "longitude": lon,
                "last_valid_gps_time": gps_time,
                "maps_url": maps_url,
                "latest": {
                    "location": {
                        "lat": lat,
                        "lon": lon,
                        "latitude": lat,
                        "longitude": lon,
                        "direction_deg": heading,
                        "heading": heading,
                        "bearing": heading,
                        "course": heading,
                        "speed_kmh": speed,
                        "gps_fix": True,
                        "gps_valid": True,
                        "gps_locked": True,
                        "gps_status": "GPS Locked",
                        "gps_source": gps_source,
                        "device_id": dev_id,
                        "gps_time": gps_time,
                        "received_at": received_at,
                    },
                    "status": {
                        "device_id": dev_id,
                        "received_at": received_at,
                        "status": "ONLINE",
                    },
                },
            })
            if batt_val is not None:
                device_update["latest"]["location"]["battery_percent"] = batt_val
                device_update["latest"]["status"]["battery_percent"] = batt_val

        outbox_payload = {
            "device_id": dev_id,
            "document_id": history_document_id,
            "telemetry": firestore_record,
            "device_update": device_update,
            "event_time": received_at,
            "location_time": gps_time,
            "has_valid_location": is_current,
        }
        payload_json = json.dumps(
            outbox_payload,
            separators=(",", ":"),
            default=_json_default
        )

        # 1. Local SQLite
        try:
            conn = sqlite3.connect(str(_core().LOCAL_DB))
            cur = conn.cursor()
            cur.execute("BEGIN")
            cur.execute("""
                INSERT OR IGNORE INTO telemetry (
                    device_id, timestamp, received_at, gps_valid, latitude, longitude,
                    speed_kmh, battery, steps, maps_url, heading, bearing, course,
                    gps_source, firestore_document_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                dev_id,
                gps_time,
                received_at,
                1 if is_gps_valid else 0,
                lat,
                lon,
                float(speed_val) if speed_val is not None else 0.0,
                batt_val,
                steps_val,
                maps_url,
                float(bearing_val) if bearing_val is not None else 0.0,
                float(bearing_val) if bearing_val is not None else 0.0,
                float(bearing_val) if bearing_val is not None else 0.0,
                gps_source,
                history_document_id
            ))
            sqlite_inserted = cur.rowcount == 1
            pending_count = cur.execute(
                "SELECT COUNT(*) FROM firestore_telemetry_outbox"
            ).fetchone()[0]
            queue_record_exists = cur.execute(
                "SELECT 1 FROM firestore_telemetry_outbox WHERE document_id = ?",
                (history_document_id,)
            ).fetchone() is not None
            if queue_record_exists or pending_count < MAX_FIRESTORE_TELEMETRY_OUTBOX_RECORDS:
                cur.execute("""
                    INSERT OR IGNORE INTO firestore_telemetry_outbox (
                        document_id, device_id, payload_json, next_attempt_at, queued_at
                    ) VALUES (?, ?, ?, 0, ?)
                """, (
                    history_document_id,
                    dev_id,
                    payload_json,
                    time.time()
                ))
            else:
                app_logger.error(
                    "Firestore telemetry outbox full device=%s limit=%d",
                    dev_id,
                    MAX_FIRESTORE_TELEMETRY_OUTBOX_RECORDS
                )
            conn.commit()
            conn.close()
            app_logger.info(
                "SQLite verified GPS telemetry saved device=%s inserted=%s source=%s",
                dev_id,
                sqlite_inserted,
                gps_source
            )
        except sqlite3.Error as exc:
            app_logger.error(
                "SQLite GPS telemetry persistence failed device=%s exception_type=%s",
                dev_id,
                type(exc).__name__
            )
            try:
                conn.rollback()
                conn.close()
            except (UnboundLocalError, sqlite3.Error):
                pass
            return False

        if wait_for_firestore:
            self.sync_pending_firestore_telemetry(
                document_id=history_document_id,
                force=True
            )
        return True

    def _sync_firestore_telemetry_payload(self, db: Any, payload: Dict[str, Any]):
        device_id = str(payload["device_id"])
        document_id = str(payload["document_id"])
        db.collection("telemetry").document(document_id).set(
            payload["telemetry"], merge=True
        )
        db.collection("devices").document(device_id).collection(
            "history"
        ).document(document_id).set(payload["telemetry"], merge=True)
        self._merge_firestore_device(
            db,
            device_id,
            payload["device_update"],
            event_time=payload["event_time"],
            location_time=payload["location_time"],
            has_valid_location=bool(payload["has_valid_location"])
        )

    def sync_pending_firestore_telemetry(
        self,
        limit: int = FIRESTORE_OUTBOX_BATCH_SIZE,
        document_id: Optional[str] = None,
        force: bool = False
    ) -> int:
        """Retry due telemetry writes from the durable SQLite outbox."""
        if not _core().is_firebase_active():
            return 0
        now = time.time()
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        try:
            if document_id is not None:
                rows = conn.execute(
                    """
                    SELECT document_id, payload_json, attempts
                    FROM firestore_telemetry_outbox
                    WHERE document_id = ? AND (next_attempt_at <= ? OR ?)
                    """,
                    (document_id, now, int(force))
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT document_id, payload_json, attempts
                    FROM firestore_telemetry_outbox
                    WHERE next_attempt_at <= ?
                    ORDER BY queued_at
                    LIMIT ?
                    """,
                    (now, max(1, min(limit, FIRESTORE_OUTBOX_BATCH_SIZE)))
                ).fetchall()
        finally:
            conn.close()
        if not rows:
            return 0

        db = _core().get_firestore_client()
        if db is None:
            return 0

        synced_count = 0
        for row in rows:
            queued_id = str(row["document_id"])
            try:
                payload = json.loads(row["payload_json"])
                self._sync_firestore_telemetry_payload(db, payload)
                conn = sqlite3.connect(str(_core().LOCAL_DB))
                try:
                    conn.execute(
                        "DELETE FROM firestore_telemetry_outbox WHERE document_id = ?",
                        (queued_id,)
                    )
                    conn.commit()
                finally:
                    conn.close()
                synced_count += 1
                app_logger.info(
                    "Firestore verified GPS telemetry sync succeeded document_id=%s",
                    queued_id
                )
            except Exception as exc:
                attempts = int(row["attempts"]) + 1
                delay = min(
                    FIRESTORE_RETRY_BASE_SECONDS ** min(attempts, 8),
                    FIRESTORE_RETRY_MAX_SECONDS
                )
                conn = sqlite3.connect(str(_core().LOCAL_DB))
                try:
                    conn.execute(
                        """
                        UPDATE firestore_telemetry_outbox
                        SET attempts = ?, next_attempt_at = ?, last_error = ?
                        WHERE document_id = ?
                        """,
                        (attempts, time.time() + delay, type(exc).__name__, queued_id)
                    )
                    conn.commit()
                finally:
                    conn.close()
                app_logger.warning(
                    "Firestore telemetry sync deferred document_id=%s attempts=%d "
                    "retry_seconds=%d exception_type=%s",
                    queued_id,
                    attempts,
                    delay,
                    type(exc).__name__
                )
        return synced_count

    def sync_pending_firestore_device_updates(
        self, limit: int = FIRESTORE_OUTBOX_BATCH_SIZE
    ) -> int:
        """Sync the latest coalesced packet state for each device."""
        if not _core().is_firebase_active():
            return 0
        now = time.time()
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute(
                """
                SELECT device_id, payload_json, attempts
                FROM firestore_device_outbox
                WHERE next_attempt_at <= ?
                ORDER BY queued_at
                LIMIT ?
                """,
                (now, max(1, min(limit, FIRESTORE_OUTBOX_BATCH_SIZE)))
            ).fetchall()
        finally:
            conn.close()
        if not rows:
            return 0

        db = _core().get_firestore_client()
        if db is None:
            return 0

        synced_count = 0
        for row in rows:
            device_id = str(row["device_id"])
            try:
                payload = json.loads(row["payload_json"])
                self._merge_firestore_device(
                    db,
                    device_id,
                    payload["update_data"],
                    event_time=payload["event_time"],
                    has_valid_location=False
                )
                conn = sqlite3.connect(str(_core().LOCAL_DB))
                try:
                    conn.execute(
                        "DELETE FROM firestore_device_outbox WHERE device_id = ?",
                        (device_id,)
                    )
                    conn.commit()
                finally:
                    conn.close()
                synced_count += 1
            except Exception as exc:
                attempts = int(row["attempts"]) + 1
                delay = min(
                    FIRESTORE_RETRY_BASE_SECONDS ** min(attempts, 8),
                    FIRESTORE_RETRY_MAX_SECONDS
                )
                conn = sqlite3.connect(str(_core().LOCAL_DB))
                try:
                    conn.execute(
                        """
                        UPDATE firestore_device_outbox
                        SET attempts = ?, next_attempt_at = ?, last_error = ?
                        WHERE device_id = ?
                        """,
                        (attempts, time.time() + delay, type(exc).__name__, device_id)
                    )
                    conn.commit()
                finally:
                    conn.close()
                app_logger.warning(
                    "Firestore device state sync deferred device=%s attempts=%d "
                    "retry_seconds=%d exception_type=%s",
                    device_id,
                    attempts,
                    delay,
                    type(exc).__name__
                )
        return synced_count

    @staticmethod
    def _devices_with_open_route_journeys() -> List[str]:
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        try:
            return [
                str(row[0]) for row in conn.execute(
                    """
                    SELECT DISTINCT device_id FROM journeys
                    WHERE status IN ('ACTIVE', 'SCHEDULED', 'PAUSED')
                      AND selected_route_id IS NOT NULL AND TRIM(selected_route_id) <> ''
                    """
                ).fetchall()
            ]
        except sqlite3.OperationalError:
            return []  # journeys table not initialised yet
        finally:
            conn.close()

    def sync_route_journey_devices(self) -> None:
        """Pull new Firestore GPS for devices that have an open approved-route journey."""
        for device_id in self._devices_with_open_route_journeys():
            try:
                self._sync_firestore_telemetry_history(
                    device_id, 200, min_interval_seconds=self.ROUTE_JOURNEY_SYNC_INTERVAL_SECONDS
                )
            except Exception as exc:
                app_logger.warning(
                    "Route journey GPS sync failed device=%s exception_type=%s",
                    device_id, type(exc).__name__
                )

    def _firestore_sync_worker(self):
        while not self._sync_worker_stop.wait(2.0):
            try:
                self.sync_pending_firestore_telemetry()
                self.sync_pending_firestore_device_updates()
            except Exception as exc:
                app_logger.error(
                    "Firestore telemetry worker failed exception_type=%s",
                    type(exc).__name__
                )
            try:
                self.sync_route_journey_devices()
            except Exception as exc:
                app_logger.error(
                    "Route journey sync worker failed exception_type=%s",
                    type(exc).__name__
                )

    def start_firestore_sync_worker(self):
        with self._sync_worker_lock:
            if self._sync_worker_thread and self._sync_worker_thread.is_alive():
                return
            self._sync_worker_stop.clear()
            self._sync_worker_thread = threading.Thread(
                target=self._firestore_sync_worker,
                daemon=True,
                name="FirestoreTelemetrySync"
            )
            self._sync_worker_thread.start()

    def stop_firestore_sync_worker(self):
        with self._sync_worker_lock:
            thread = self._sync_worker_thread
            self._sync_worker_stop.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5)
        with self._sync_worker_lock:
            if self._sync_worker_thread is thread:
                self._sync_worker_thread = None
