"""Device persistence: SQLite snapshot, Firestore merge, cached reads."""

import json
import sqlite3
import threading
import time
from typing import Dict, Any, List, Optional
from google.cloud import firestore as cloud_firestore
from ...utils.logger import app_logger
from ...utils.datetime_utils import current_iso_timestamp
from .common import (
    MAX_FIRESTORE_TELEMETRY_OUTBOX_RECORDS,
    _battery_fields,
    _json_default,
    parse_iso_timestamp,
    normalize_iso_timestamp,
    is_newer_timestamp,
    valid_coordinate_pair,
    is_gps_valid_flag,
    normalize_verified_gps_fix,
)
from ._core import _core


class DeviceStoreMixin:
    """Device persistence: SQLite snapshot, Firestore merge, cached reads."""

    @staticmethod
    def _merge_device_snapshots(
        remote: Optional[Dict[str, Any]],
        local: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        if remote is None:
            return dict(local) if local is not None else None
        if local is None:
            return dict(remote)

        remote_seen = parse_iso_timestamp(remote.get("last_seen"))
        local_seen = parse_iso_timestamp(local.get("last_seen"))
        if local_seen is not None and (remote_seen is None or local_seen > remote_seen):
            merged = dict(remote)
            merged.update({key: value for key, value in local.items() if value is not None})
        else:
            merged = dict(local)
            merged.update(remote)

        remote_fix = parse_iso_timestamp(remote.get("last_valid_gps_time"))
        local_fix = parse_iso_timestamp(local.get("last_valid_gps_time"))
        location_source = (
            local
            if local_fix is not None and (remote_fix is None or local_fix >= remote_fix)
            else remote
        )
        for key in (
            "last_latitude",
            "last_longitude",
            "latitude",
            "longitude",
            "lat",
            "lon",
            "lng",
            "last_valid_gps_time",
            "gps_source",
            "maps_url",
            "last_fix",
            "latest",
        ):
            if location_source.get(key) is not None:
                merged[key] = location_source[key]
        return merged

    @staticmethod
    def _get_local_device(device_id: str) -> Optional[Dict[str, Any]]:
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT * FROM devices WHERE device_id = ?",
                (device_id,)
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    @staticmethod
    def _get_local_devices() -> List[Dict[str, Any]]:
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        try:
            return [
                dict(row)
                for row in conn.execute("SELECT * FROM devices").fetchall()
            ]
        finally:
            conn.close()

    def _enqueue_device_state(self, device_id: str, gps_state_supplied: bool):
        device = self._get_local_device(device_id)
        if device is None:
            return

        excluded_fields = {
            "last_latitude",
            "last_longitude",
            "latitude",
            "longitude",
            "lat",
            "lon",
            "lng",
            "last_valid_gps_time",
            "gps_source",
            "maps_url",
        }
        sync_doc = {
            key: value
            for key, value in device.items()
            if value is not None and key not in excluded_fields
        }
        sync_doc["status"] = device.get("status", "ONLINE")
        sync_doc["last_seen"] = normalize_iso_timestamp(device.get("last_seen"))
        if gps_state_supplied:
            gps_valid = is_gps_valid_flag(device.get("gps_valid"))
            sync_doc.update({
                "gps_valid": gps_valid,
                "gps_fix": gps_valid,
                "gps_locked": gps_valid,
                "gps_status": device.get("gps_status") or "No Fix",
            })
        else:
            for key in ("gps_valid", "gps_fix", "gps_locked", "gps_status"):
                sync_doc.pop(key, None)

        battery = device.get("battery")
        if battery is not None:
            sync_doc.update(_battery_fields(battery))
        if device.get("is_charging") is not None:
            charging = bool(device.get("is_charging"))
            sync_doc.update({
                "charging": charging,
                "charge_status": "charging" if charging else "discharging",
            })
        heading = device.get("heading") or device.get("bearing") or device.get("course")
        if heading is not None:
            heading_value = float(heading)
            sync_doc.update({
                "heading": heading_value,
                "bearing": heading_value,
                "course": heading_value,
                "direction": heading_value,
                "direction_deg": heading_value,
                "angle": heading_value,
                "rotation": heading_value,
            })
        speed = device.get("speed") or device.get("speed_kmh")
        if speed is not None:
            sync_doc["speed"] = float(speed)
            sync_doc["speed_kmh"] = float(speed)

        event_time = sync_doc["last_seen"] or current_iso_timestamp()
        sync_doc["last_seen"] = event_time
        payload_json = json.dumps({
            "device_id": device_id,
            "update_data": sync_doc,
            "event_time": event_time,
        }, separators=(",", ":"), default=_json_default)
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        try:
            existing = conn.execute(
                "SELECT payload_json FROM firestore_device_outbox WHERE device_id = ?",
                (device_id,)
            ).fetchone()
            if existing is not None:
                previous = json.loads(existing[0])
                if not is_newer_timestamp(event_time, previous.get("event_time"), allow_equal=True):
                    return
            elif conn.execute(
                "SELECT COUNT(*) FROM firestore_device_outbox"
            ).fetchone()[0] >= MAX_FIRESTORE_TELEMETRY_OUTBOX_RECORDS:
                app_logger.error(
                    "Firestore device outbox full device=%s limit=%d",
                    device_id,
                    MAX_FIRESTORE_TELEMETRY_OUTBOX_RECORDS
                )
                return

            conn.execute("""
                INSERT INTO firestore_device_outbox (
                    device_id, payload_json, attempts, next_attempt_at, queued_at, last_error
                ) VALUES (?, ?, 0, 0, ?, NULL)
                ON CONFLICT(device_id) DO UPDATE SET
                    payload_json = excluded.payload_json,
                    attempts = 0,
                    next_attempt_at = 0,
                    queued_at = excluded.queued_at,
                    last_error = NULL
            """, (device_id, payload_json, time.time()))
            conn.commit()
        finally:
            conn.close()

    def save_device(
        self, device_data: Dict[str, Any], sync_firestore: bool = True
    ) -> bool:
        """
        Saves device telemetry and state to SQLite and Firebase Firestore.
        Preserves previous valid coordinates and battery readings without mock defaults.
        """
        dev_id = device_data["device_id"]
        batt_val = device_data.get("battery") if device_data.get("battery") is not None else device_data.get("battery_level")
        steps_val = device_data.get("steps")
        charging_value = device_data.get("is_charging")
        if charging_value is None:
            charging_value = device_data.get("charging")
        has_charging_value = charging_value is not None
        is_charging_val = 1 if charging_value else 0
        heading_val = (
            device_data.get("heading")
            if device_data.get("heading") is not None
            else (device_data.get("bearing") if device_data.get("bearing") is not None else device_data.get("course"))
        )
        speed_val = device_data.get("speed_kmh") if device_data.get("speed_kmh") is not None else device_data.get("speed")
        incoming_lat = device_data.get("last_latitude")
        if incoming_lat is None:
            incoming_lat = device_data.get("latitude", device_data.get("lat"))
        incoming_lon = device_data.get("last_longitude")
        if incoming_lon is None:
            incoming_lon = device_data.get("longitude", device_data.get("lon", device_data.get("lng")))
        verified_fix = normalize_verified_gps_fix(
            device_data.get("gps_valid", False),
            incoming_lat,
            incoming_lon,
            device_data.get("last_valid_gps_time"),
            device_data.get("gps_source"),
            max_age_seconds=None
        )
        incoming_position = verified_fix[:2] if verified_fix else valid_coordinate_pair(incoming_lat, incoming_lon)
        incoming_fix_time = verified_fix[2] if verified_fix else normalize_iso_timestamp(device_data.get("last_valid_gps_time"))
        incoming_fix_is_valid = verified_fix is not None or (incoming_position is not None and incoming_fix_time is not None)
        gps_state_supplied = "gps_valid" in device_data or "gps_status" in device_data
        received_at = normalize_iso_timestamp(device_data.get("last_seen")) or current_iso_timestamp()
        gps_valid_value = is_gps_valid_flag(device_data.get("gps_valid", False))
        gps_status_value = device_data.get("gps_status", "No Fix")

        # 1. Local SQLite Backup
        sqlite_saved = True
        try:
            conn = sqlite3.connect(str(_core().LOCAL_DB))
            cur = conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            existing = cur.execute(
                "SELECT * FROM devices WHERE device_id = ?", (dev_id,)
            ).fetchone()
            columns = [column[1] for column in cur.execute("PRAGMA table_info(devices)").fetchall()]
            previous = dict(zip(columns, existing)) if existing else {}

            last_lat = previous.get("last_latitude")
            last_lon = previous.get("last_longitude")
            last_valid_gps_time = previous.get("last_valid_gps_time")
            maps_url = previous.get("maps_url")
            accepted_fix = (
                incoming_fix_is_valid
                and incoming_position is not None
                and incoming_fix_time is not None
                and is_newer_timestamp(incoming_fix_time, last_valid_gps_time)
            )
            gps_source_value = (
                (verified_fix[3] if verified_fix else device_data.get("gps_source"))
                if accepted_fix
                else (device_data.get("gps_source") or previous.get("gps_source"))
            )
            if accepted_fix and incoming_position is not None and incoming_fix_time is not None:
                last_lat, last_lon = incoming_position
                last_valid_gps_time = incoming_fix_time
                maps_url = f"https://maps.google.com/?q={last_lat:.6f},{last_lon:.6f}"

            state_is_newer = gps_state_supplied and is_newer_timestamp(
                received_at, previous.get("last_seen"), allow_equal=True
            )
            if state_is_newer:
                incoming_gps_valid = is_gps_valid_flag(device_data.get("gps_valid", False))
                gps_valid_value = 1 if incoming_gps_valid else 0
                gps_status_value = device_data.get("gps_status", "GPS Locked" if incoming_gps_valid else "No Fix")
            else:
                gps_valid_value = previous.get("gps_valid", 0)
                gps_status_value = previous.get("gps_status", "No Fix")
            last_seen_value = (
                received_at
                if is_newer_timestamp(received_at, previous.get("last_seen"), allow_equal=True)
                else previous.get("last_seen")
            )
            battery_value = batt_val if batt_val is not None else previous.get("battery")
            steps_value = steps_val if steps_val is not None else previous.get("steps")
            heart_rate_value = (
                device_data.get("heart_rate")
                if device_data.get("heart_rate") is not None
                else previous.get("heart_rate")
            )
            charging_db_value = (
                is_charging_val if has_charging_value else previous.get("is_charging", 0)
            )
            heading_db_value = (
                float(heading_val)
                if heading_val is not None
                else previous.get("heading")
            )
            speed_db_value = (
                float(speed_val)
                if speed_val is not None
                else previous.get("speed")
            )

            cur.execute("""
                INSERT INTO devices (
                    device_id, maker, wearer_name, case_number, last_seen,
                    battery, steps, heart_rate, status, last_latitude, last_longitude, maps_url,
                    heading, bearing, course, speed, is_charging, last_valid_gps_time, gps_status, gps_valid,
                    gps_source
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(device_id) DO UPDATE SET
                    maker = excluded.maker,
                    wearer_name = excluded.wearer_name,
                    case_number = excluded.case_number,
                    last_seen = excluded.last_seen,
                    battery = excluded.battery,
                    steps = excluded.steps,
                    heart_rate = excluded.heart_rate,
                    status = excluded.status,
                    last_latitude = excluded.last_latitude,
                    last_longitude = excluded.last_longitude,
                    maps_url = excluded.maps_url,
                    heading = excluded.heading,
                    bearing = excluded.bearing,
                    course = excluded.course,
                    speed = excluded.speed,
                    is_charging = excluded.is_charging,
                    last_valid_gps_time = excluded.last_valid_gps_time,
                    gps_status = excluded.gps_status,
                    gps_valid = excluded.gps_valid,
                    gps_source = excluded.gps_source
            """, (
                dev_id,
                device_data.get("maker") or previous.get("maker"),
                device_data.get("wearer_name") or previous.get("wearer_name"),
                device_data.get("case_number") or previous.get("case_number"),
                last_seen_value,
                battery_value,
                steps_value,
                heart_rate_value,
                device_data.get("status", previous.get("status", "ACTIVE")),
                last_lat,
                last_lon,
                maps_url,
                heading_db_value,
                heading_db_value,
                heading_db_value,
                speed_db_value,
                charging_db_value,
                last_valid_gps_time,
                gps_status_value,
                gps_valid_value,
                gps_source_value
            ))
            conn.commit()
        except Exception as e:
            sqlite_saved = False
            if "conn" in locals():
                conn.rollback()
            app_logger.error(f"SQLite save_device error: {e}")
        finally:
            if "conn" in locals():
                conn.close()
        self._invalidate_device_caches(dev_id)

        if not sync_firestore:
            if not sqlite_saved:
                return False
            self._enqueue_device_state(dev_id, gps_state_supplied)
            return True

        # 2. Asynchronous Firestore Sync
        if _core().is_firebase_active():
            def _bg_sync():
                try:
                    db = _core().get_firestore_client()
                    if db:
                        ts = received_at
                        sync_doc: Dict[str, Any] = {
                            key: value for key, value in device_data.items()
                            if value is not None
                        }
                        for key in (
                            "last_latitude", "last_longitude", "latitude", "longitude",
                            "lat", "lon", "lng", "last_valid_gps_time", "maps_url", "latest",
                            "last_fix", "gps_source", "gps_valid", "gps_fix", "gps_locked",
                            "gps_status"
                        ):
                            sync_doc.pop(key, None)

                        sync_doc["status"] = device_data.get("status", "ONLINE")
                        sync_doc["last_seen"] = ts

                        if heading_val is not None:
                            h = float(heading_val)
                            sync_doc.update({
                                "heading": h,
                                "bearing": h,
                                "course": h,
                                "direction": h,
                                "direction_deg": h,
                                "angle": h,
                                "rotation": h
                            })
                        else:
                            h = 0.0
                        if speed_val is not None:
                            spd = float(speed_val)
                            sync_doc["speed"] = spd
                            sync_doc["speed_kmh"] = spd
                        else:
                            spd = 0.0

                        if gps_state_supplied:
                            is_valid_fix = bool(gps_valid_value)
                            sync_doc.update({
                                "gps_valid": is_valid_fix,
                                "gps_fix": is_valid_fix,
                                "gps_locked": is_valid_fix,
                                "gps_status": gps_status_value
                            })

                        if batt_val is not None:
                            sync_doc.update(_battery_fields(batt_val))

                        location = incoming_position if (incoming_fix_is_valid or accepted_fix) else None
                        fix_ts = incoming_fix_time or last_valid_gps_time
                        if location is not None and fix_ts is not None:
                            lat, lon = location
                            sync_doc.update({
                                "last_latitude": lat,
                                "last_longitude": lon,
                                "lat": lat,
                                "lon": lon,
                                "latitude": lat,
                                "longitude": lon,
                                "last_valid_gps_time": fix_ts,
                                "maps_url": f"https://maps.google.com/?q={lat:.6f},{lon:.6f}"
                            })
                            gps_source = (verified_fix[3] if verified_fix else None) or gps_source_value
                            if gps_source:
                                sync_doc["gps_source"] = gps_source
                                sync_doc["last_fix"] = {
                                    "at": fix_ts,
                                    "lat": lat,
                                    "lon": lon,
                                    "gps_source": gps_source,
                                    "gps_valid": True
                                }
                            sync_doc["latest"] = {
                                "location": {
                                    "lat": lat,
                                    "lon": lon,
                                    "latitude": lat,
                                    "longitude": lon,
                                    "direction_deg": h,
                                    "heading": h,
                                    "bearing": h,
                                    "course": h,
                                    "speed_kmh": spd,
                                    "gps_fix": True,
                                    "gps_valid": True,
                                    "gps_locked": True,
                                    "gps_status": "GPS Locked",
                                    "gps_source": gps_source,
                                    "device_id": dev_id,
                                    "gps_time": incoming_fix_time,
                                    "received_at": ts
                                },
                                "status": {
                                    "device_id": dev_id,
                                    "received_at": ts,
                                    "status": device_data.get("status", "ONLINE")
                                }
                            }
                            if batt_val is not None:
                                sync_doc["latest"]["location"]["battery_percent"] = batt_val
                                sync_doc["latest"]["status"]["battery_percent"] = batt_val

                        self._merge_firestore_device(
                            db,
                            dev_id,
                            sync_doc,
                            event_time=ts,
                            location_time=incoming_fix_time,
                            has_valid_location=location is not None
                        )
                except Exception as e:
                    app_logger.error(f"Firestore save_device sync error for {dev_id}: {e}")

            threading.Thread(target=_bg_sync, daemon=True).start()
        return sqlite_saved

    @staticmethod
    def _merge_firestore_device(
        db: Any,
        device_id: str,
        update_data: Dict[str, Any],
        event_time: Any,
        location_time: Any = None,
        has_valid_location: bool = False
    ):
        """Atomically merge device telemetry without allowing an older fix to win."""
        doc_ref = db.collection("devices").document(device_id)
        location_fields = {
            "last_latitude", "last_longitude", "latitude", "longitude", "lat",
            "lon", "lng", "last_valid_gps_time", "last_fix", "gps_source", "maps_url",
            "latest"
        }
        gps_state_fields = {"gps_valid", "gps_fix", "gps_locked", "gps_status"}

        @cloud_firestore.transactional
        def _apply(transaction):
            snapshot = doc_ref.get(transaction=transaction)
            current = snapshot.to_dict() if snapshot.exists else {}
            patch = dict(update_data)

            if not is_newer_timestamp(event_time, current.get("last_seen"), allow_equal=True):
                for key in gps_state_fields:
                    patch.pop(key, None)
            if not has_valid_location or not is_newer_timestamp(
                location_time, current.get("last_valid_gps_time")
            ):
                for key in location_fields:
                    patch.pop(key, None)
            if not is_newer_timestamp(event_time, current.get("last_seen"), allow_equal=True):
                patch["last_seen"] = current.get("last_seen")

            transaction.set(doc_ref, patch, merge=True)

        _apply(db.transaction())

    def get_devices(self) -> List[Dict[str, Any]]:
        """
        Fetches all devices from Firebase Firestore when active;
        falls back to SQLite with explicit logging if Firebase is offline.
        """
        now = time.monotonic()
        with self._device_cache_lock:
            cached_devices = self._devices_cache
        if (
            cached_devices
            and time.monotonic() - cached_devices[0] < self.DEVICES_CACHE_TTL_SECONDS
        ):
            local_by_id = {
                str(device.get("device_id")): device
                for device in self._get_local_devices()
            }
            return [
                self._enrich_device_dict(
                    self._merge_device_snapshots(
                        device,
                        local_by_id.get(str(device.get("device_id")))
                    ) or dict(device)
                )
                for device in cached_devices[1]
            ]

        if _core().is_firebase_active() and now >= self._devices_firestore_retry_at:
            try:
                db = _core().get_firestore_client()
                if db:
                    docs = db.collection("devices").stream(timeout=2.0)
                    remote_devices = []
                    for doc in docs:
                        did = str(doc.id)
                        if did.startswith("TEST_") or did.startswith("test_") or did == "863758061830999":
                            continue
                        d = doc.to_dict() or {}
                        d["device_id"] = did
                        remote_devices.append(d)
                    self._devices_firestore_failures = 0
                    self._devices_firestore_retry_at = 0.0
                    local_by_id = {
                        str(device.get("device_id")): device
                        for device in self._get_local_devices()
                    }
                    merged_devices = [
                        self._merge_device_snapshots(
                            device,
                            local_by_id.pop(str(device.get("device_id")), None)
                        ) or device
                        for device in remote_devices
                    ]
                    merged_devices.extend(local_by_id.values())
                    formatted = [
                        self._enrich_device_dict(dict(device))
                        for device in merged_devices
                    ]
                    with self._device_cache_lock:
                        self._devices_cache = (time.monotonic(), [dict(d) for d in formatted])
                    return formatted
            except Exception as exc:
                self._devices_firestore_failures += 1
                err_str = str(exc)
                is_quota = "Quota exceeded" in err_str or "RESOURCE_EXHAUSTED" in err_str or "ResourceExhausted" in type(exc).__name__
                if is_quota:
                    delay = self.FIRESTORE_READ_RETRY_MAX_SECONDS
                else:
                    delay = min(
                        self.FIRESTORE_READ_RETRY_BASE_SECONDS
                        * (2 ** min(self._devices_firestore_failures - 1, 6)),
                        self.FIRESTORE_READ_RETRY_MAX_SECONDS
                    )
                self._devices_firestore_retry_at = time.monotonic() + delay
                app_logger.warning(
                    "Firestore get_devices deferred retry_seconds=%d exception_type=%s",
                    delay,
                    type(exc).__name__
                )

        # Local records are authoritative for packets accepted by this receiver.
        local_devices = self._get_local_devices()
        if cached_devices:
            local_by_id = {
                str(device.get("device_id")): device for device in local_devices
            }
            merged = [
                self._merge_device_snapshots(
                    device,
                    local_by_id.pop(str(device.get("device_id")), None)
                ) or dict(device)
                for device in cached_devices[1]
            ]
            merged.extend(local_by_id.values())
        else:
            merged = local_devices
        formatted = [self._enrich_device_dict(dict(device)) for device in merged]
        with self._device_cache_lock:
            self._devices_cache = (time.monotonic(), [dict(d) for d in formatted])
        return formatted

    def get_device(self, device_id: str) -> Optional[Dict[str, Any]]:
        """
        Fetches single device details from Firestore when active;
        falls back to SQLite with explicit logging if Firebase is offline.
        """
        local_device = self._get_local_device(device_id)
        if str(device_id).startswith("TEST_") or str(device_id).startswith("test_"):
            return self._enrich_device_dict(local_device) if local_device else None

        cached_device = self._cached_device(device_id, allow_expired=True)
        fresh_cached_device = self._cached_device(device_id)
        if fresh_cached_device is not None:
            merged = self._merge_device_snapshots(fresh_cached_device, local_device)
            return self._enrich_device_dict(merged or fresh_cached_device)

        if (
            _core().is_firebase_active()
            and time.monotonic() >= self._device_firestore_retry_at.get(device_id, 0.0)
        ):
            try:
                db = _core().get_firestore_client()
                if db:
                    doc = db.collection("devices").document(device_id).get(timeout=2.0)
                    if doc.exists:
                        d = doc.to_dict() or {}
                        d["device_id"] = doc.id
                        self._device_firestore_failures.pop(device_id, None)
                        self._device_firestore_retry_at.pop(device_id, None)
                        merged = self._merge_device_snapshots(d, local_device) or d
                        enriched = self._enrich_device_dict(merged)
                        self._cache_device(device_id, merged)
                        return enriched
            except Exception as exc:
                err_str = str(exc)
                is_quota = "Quota exceeded" in err_str or "RESOURCE_EXHAUSTED" in err_str or "ResourceExhausted" in type(exc).__name__
                self._record_device_read_failure(device_id, is_quota_exceeded=is_quota)
                retry_in = max(
                    0,
                    int(
                        self._device_firestore_retry_at[device_id]
                        - time.monotonic()
                    )
                )
                app_logger.warning(
                    "Firestore get_device deferred device=%s retry_seconds=%d "
                    "exception_type=%s",
                    device_id,
                    retry_in,
                    type(exc).__name__
                )

        fallback = self._merge_device_snapshots(cached_device, local_device)
        if fallback is not None:
            enriched = self._enrich_device_dict(fallback)
            self._cache_device(device_id, fallback)
            return enriched
        return None

    def get_local_device(self, device_id: str) -> Optional[Dict[str, Any]]:
        """Read the receiver's SQLite-authoritative device snapshot without cloud I/O."""
        device = self._get_local_device(device_id)
        return self._enrich_device_dict(device) if device is not None else None

    def update_device_wearer(self, device_id: str, wearer_name: str, case_number: str):
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        cur = conn.cursor()
        cur.execute(
            "UPDATE devices SET wearer_name = ?, case_number = ? WHERE device_id = ?",
            (wearer_name, case_number, device_id)
        )
        conn.commit()
        conn.close()
        self._invalidate_device_caches(device_id)

        if _core().is_firebase_active():
            def _bg_sync():
                try:
                    db = _core().get_firestore_client()
                    if db:
                        db.collection("devices").document(device_id).set({
                            "wearer_name": wearer_name,
                            "case_number": case_number
                        }, merge=True)
                except Exception as e:
                    app_logger.error(f"Firestore update_device_wearer error: {e}")
            threading.Thread(target=_bg_sync, daemon=True).start()
