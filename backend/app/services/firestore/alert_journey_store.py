"""Alert and journey persistence in SQLite with asynchronous Firestore sync."""

import json
import sqlite3
import threading
import time
from typing import Dict, Any, List, Optional
from ...utils.logger import app_logger
from ...utils.datetime_utils import current_iso_timestamp
from ._core import _core


class AlertJourneyStoreMixin:
    """Alert and journey persistence in SQLite with asynchronous Firestore sync."""

    def save_alert(self, alert_data: Dict[str, Any]):
        try:
            conn = sqlite3.connect(str(_core().LOCAL_DB))
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO alerts (
                    device_id, timestamp, alert_type, message, latitude, longitude,
                    status, acknowledged_by, resolved_by, notes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                alert_data["device_id"],
                alert_data["timestamp"],
                alert_data["alert_type"],
                alert_data["message"],
                alert_data.get("latitude"),
                alert_data.get("longitude"),
                alert_data.get("status", "NEW"),
                alert_data.get("acknowledged_by"),
                alert_data.get("resolved_by"),
                alert_data.get("notes")
            ))
            conn.commit()
            conn.close()
        except Exception as e:
            app_logger.error(f"SQLite save_alert error: {e}")

        if _core().is_firebase_active():
            def _bg_sync():
                try:
                    db = _core().get_firestore_client()
                    if db:
                        doc_id = str(alert_data.get("alert_id") or alert_data.get("id") or f"alt_{alert_data.get('device_id')}_{alert_data.get('alert_type')}")
                        db.collection("alerts").document(doc_id).set(alert_data, merge=True)
                except Exception as e:
                    app_logger.error(f"Firestore save_alert error: {e}")
            threading.Thread(target=_bg_sync, daemon=True).start()

    def get_recent_alerts(self, limit: int = 20) -> List[Dict[str, Any]]:
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        rows = cur.execute("SELECT * FROM alerts ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        conn.close()
        formatted = []
        for r in rows:
            d = dict(r)
            d.setdefault("imei", d.get("device_id"))
            d.setdefault("device", d.get("device_id"))
            d.setdefault("date", d.get("timestamp"))
            d.setdefault("created_at", d.get("timestamp"))
            d.setdefault("type", d.get("alert_type"))
            d.setdefault("severity", "warning" if d.get("alert_type") != "SOS" else "critical")
            formatted.append(d)
        return formatted

    def save_journey(self, journey_data: Dict[str, Any]):
        """
        Saves journey metadata and route coordinates to SQLite and Firebase Firestore.
        Synchronizes to both top-level 'journeys' and 'devices/{device_id}/journeys'.
        """
        j_id = journey_data["journey_id"]
        dev_id = journey_data["device_id"]
        status = journey_data.get("status", "ACTIVE")
        st = journey_data.get("start_time")
        et = journey_data.get("end_time")

        sl = journey_data.get("start_location") or {}
        el = journey_data.get("end_location") or {}
        s_lat = sl.get("latitude") if sl.get("latitude") is not None else journey_data.get("start_latitude")
        s_lon = sl.get("longitude") if sl.get("longitude") is not None else journey_data.get("start_longitude")
        e_lat = el.get("latitude") if el.get("latitude") is not None else journey_data.get("end_latitude")
        e_lon = el.get("longitude") if el.get("longitude") is not None else journey_data.get("end_longitude")

        dist_km = float(journey_data.get("total_distance_km", 0.0))
        dur_sec = int(journey_data.get("duration_seconds", 0))
        dur_fmt = str(journey_data.get("duration_formatted", "00:00:00"))
        pts_count = int(journey_data.get("points_count", len(journey_data.get("route_coordinates", []))))
        route_json = json.dumps(journey_data.get("route_coordinates", []))
        created_at = journey_data.get("created_at") or current_iso_timestamp()
        updated_at = journey_data.get("updated_at") or current_iso_timestamp()

        # 1. Local SQLite Backup
        try:
            conn = sqlite3.connect(str(_core().LOCAL_DB))
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO journeys (
                    journey_id, device_id, status, start_time, end_time,
                    start_latitude, start_longitude, end_latitude, end_longitude,
                    total_distance_km, duration_seconds, duration_formatted,
                    points_count, route_coordinates_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(journey_id) DO UPDATE SET
                    status = excluded.status,
                    end_time = excluded.end_time,
                    start_latitude = COALESCE(excluded.start_latitude, journeys.start_latitude),
                    start_longitude = COALESCE(excluded.start_longitude, journeys.start_longitude),
                    end_latitude = COALESCE(excluded.end_latitude, journeys.end_latitude),
                    end_longitude = COALESCE(excluded.end_longitude, journeys.end_longitude),
                    total_distance_km = excluded.total_distance_km,
                    duration_seconds = excluded.duration_seconds,
                    duration_formatted = excluded.duration_formatted,
                    points_count = excluded.points_count,
                    route_coordinates_json = excluded.route_coordinates_json,
                    updated_at = excluded.updated_at
            """, (
                j_id, dev_id, status, st, et,
                s_lat, s_lon, e_lat, e_lon,
                dist_km, dur_sec, dur_fmt,
                pts_count, route_json, created_at, updated_at
            ))
            conn.commit()
            conn.close()
        except Exception as e:
            app_logger.error(f"SQLite save_journey error: {e}")

        # Invalidate in-memory journey cache immediately on change
        with self._journey_cache_lock:
            self._active_journey_cache.pop(dev_id, None)
            self._device_journeys_cache.pop(dev_id, None)

        # 2. Async Firestore Sync
        if _core().is_firebase_active():
            def _bg_sync():
                try:
                    db = _core().get_firestore_client()
                    if db:
                        sync_payload = {
                            **journey_data,
                            "id": j_id,
                            "journey_id": j_id,
                            "device_id": dev_id,
                            "status": status,
                            "start_time": st,
                            "end_time": et,
                            "start_latitude": s_lat,
                            "start_longitude": s_lon,
                            "start_location": sl or ({"latitude": s_lat, "longitude": s_lon, "timestamp": st} if s_lat is not None and s_lon is not None else None),
                            "end_latitude": e_lat,
                            "end_longitude": e_lon,
                            "end_location": el or ({"latitude": e_lat, "longitude": e_lon, "timestamp": et} if e_lat is not None and e_lon is not None else None),
                            "total_distance_km": dist_km,
                            "duration_seconds": dur_sec,
                            "duration_formatted": dur_fmt,
                            "points_count": pts_count,
                            "created_at": created_at,
                            "updated_at": updated_at
                        }
                        # Save in top-level collection and device subcollection
                        db.collection("journeys").document(j_id).set(sync_payload, merge=True)
                        db.collection("devices").document(dev_id).collection("journeys").document(j_id).set(sync_payload, merge=True)
                        # Also update active_journey_id on parent device
                        db.collection("devices").document(dev_id).set({
                            "active_journey_id": j_id if status == "ACTIVE" else None
                        }, merge=True)
                except Exception as e:
                    app_logger.error(f"Firestore save_journey error for {j_id}: {e}")

            threading.Thread(target=_bg_sync, daemon=True).start()

    def get_active_journey(self, device_id: str) -> Optional[Dict[str, Any]]:
        """Retrieves currently ACTIVE journey for a device."""
        now = time.monotonic()
        with self._journey_cache_lock:
            cached = self._active_journey_cache.get(device_id)
            if cached and now - cached[0] < self.JOURNEY_CACHE_TTL_SECONDS:
                return dict(cached[1]) if cached[1] else None

        # Check local SQLite first (authoritative and fast)
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        row = cur.execute(
            "SELECT * FROM journeys WHERE device_id = ? AND status = 'ACTIVE' ORDER BY created_at DESC LIMIT 1",
            (device_id,)
        ).fetchone()
        conn.close()
        if row:
            d = dict(row)
            try:
                d["route_coordinates"] = json.loads(d.get("route_coordinates_json") or "[]")
            except Exception:
                d["route_coordinates"] = []
            if d.get("start_latitude") is not None and d.get("start_longitude") is not None:
                d["start_location"] = {
                    "latitude": d["start_latitude"],
                    "longitude": d["start_longitude"],
                    "timestamp": d.get("start_time")
                }
            if d.get("end_latitude") is not None and d.get("end_longitude") is not None:
                d["end_location"] = {
                    "latitude": d["end_latitude"],
                    "longitude": d["end_longitude"],
                    "timestamp": d.get("end_time")
                }
            with self._journey_cache_lock:
                self._active_journey_cache[device_id] = (now, dict(d))
            return d

        if _core().is_firebase_active():
            try:
                db = _core().get_firestore_client()
                if db:
                    dev_doc = db.collection("devices").document(device_id).get(timeout=2.0)
                    if dev_doc.exists:
                        active_id = dev_doc.to_dict().get("active_journey_id")
                        if active_id:
                            j_doc = db.collection("journeys").document(active_id).get(timeout=2.0)
                            if j_doc.exists:
                                d = j_doc.to_dict()
                                d["id"] = j_doc.id
                                with self._journey_cache_lock:
                                    self._active_journey_cache[device_id] = (now, dict(d))
                                return d
            except Exception as e:
                app_logger.error(f"Firestore get_active_journey failed: {e}")

        with self._journey_cache_lock:
            self._active_journey_cache[device_id] = (now, None)
        return None

    def get_device_journeys(self, device_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        """Retrieves all journeys for a device in reverse chronological order."""
        now = time.monotonic()
        with self._journey_cache_lock:
            cached = self._device_journeys_cache.get(device_id)
            if cached and now - cached[0] < self.JOURNEY_CACHE_TTL_SECONDS:
                return [dict(j) for j in cached[1][:limit]]

        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        rows = cur.execute(
            "SELECT * FROM journeys WHERE device_id = ? ORDER BY julianday(start_time) DESC, created_at DESC LIMIT ?",
            (device_id, limit * 2)
        ).fetchall()
        conn.close()
        local_results = []
        seen_start_times = set()
        for r in rows:
            d = dict(r)
            st = d.get("start_time") or d.get("created_at")
            if st and st in seen_start_times:
                continue
            if st:
                seen_start_times.add(st)
            try:
                d["route_coordinates"] = json.loads(d.get("route_coordinates_json") or "[]")
            except Exception:
                d["route_coordinates"] = []
            if d.get("start_latitude") is not None and d.get("start_longitude") is not None:
                d["start_location"] = {
                    "latitude": d["start_latitude"],
                    "longitude": d["start_longitude"],
                    "timestamp": d.get("start_time")
                }
            if d.get("end_latitude") is not None and d.get("end_longitude") is not None:
                d["end_location"] = {
                    "latitude": d["end_latitude"],
                    "longitude": d["end_longitude"],
                    "timestamp": d.get("end_time")
                }
            local_results.append(d)
            if len(local_results) >= limit:
                break

        if local_results:
            with self._journey_cache_lock:
                self._device_journeys_cache[device_id] = (now, [dict(j) for j in local_results])
            return local_results

        if _core().is_firebase_active():
            try:
                db = _core().get_firestore_client()
                if db:
                    docs = db.collection("devices").document(device_id).collection("journeys")\
                        .order_by("created_at", direction="DESCENDING")\
                        .limit(limit)\
                        .stream(timeout=2.0)
                    results = []
                    for d in docs:
                        data = d.to_dict()
                        data["id"] = d.id
                        results.append(data)
                    if results:
                        with self._journey_cache_lock:
                            self._device_journeys_cache[device_id] = (now, [dict(j) for j in results])
                        return results
            except Exception as e:
                app_logger.error(f"Firestore get_device_journeys failed: {e}")

        return local_results

    def get_journey(self, journey_id: str) -> Optional[Dict[str, Any]]:
        """Retrieves a single journey by ID."""
        if _core().is_firebase_active():
            try:
                db = _core().get_firestore_client()
                if db:
                    doc = db.collection("journeys").document(journey_id).get(timeout=2.0)
                    if doc.exists:
                        data = doc.to_dict()
                        data["id"] = doc.id
                        return data
            except Exception as e:
                app_logger.error(f"Firestore get_journey failed: {e}")

        conn = sqlite3.connect(str(_core().LOCAL_DB))
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        row = cur.execute("SELECT * FROM journeys WHERE journey_id = ?", (journey_id,)).fetchone()
        conn.close()
        if row:
            d = dict(row)
            try:
                d["route_coordinates"] = json.loads(d.get("route_coordinates_json") or "[]")
            except Exception:
                d["route_coordinates"] = []
            if d.get("start_latitude") is not None and d.get("start_longitude") is not None:
                d["start_location"] = {
                    "latitude": d["start_latitude"],
                    "longitude": d["start_longitude"],
                    "timestamp": d.get("start_time")
                }
            if d.get("end_latitude") is not None and d.get("end_longitude") is not None:
                d["end_location"] = {
                    "latitude": d["end_latitude"],
                    "longitude": d["end_longitude"],
                    "timestamp": d.get("end_time")
                }
            return d
        return None
