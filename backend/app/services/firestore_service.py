"""
Firestore / SQLite data layer (facade).

The implementation is split by component in app/services/firestore/:
  local_schema        SQLite schema and migrations
  device_enrichment   API view of a device (verified location, GPS status, vitals)
  device_store        device persistence and Firestore merge
  telemetry_outbox    telemetry persistence, outbox delivery, background worker
  history_import      import of verified GPS fixes from Firestore history
  location_queries    latest / last-known location and history queries
  alert_journey_store alert and journey persistence
This module keeps the public API: `firestore_service`, `FirestoreService`, LOCAL_DB and the
GPS/timestamp helpers are imported from here exactly as before.
"""

# Module attributes kept for callers/tests that reach these through this module
# (e.g. patch.object(firestore_service_module.sqlite3, "connect", ...)).
import hashlib  # noqa: F401
import json  # noqa: F401
import math  # noqa: F401
import sqlite3  # noqa: F401
import threading
import time  # noqa: F401
from datetime import datetime, timezone  # noqa: F401
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple

from google.cloud import firestore as cloud_firestore  # noqa: F401
from ..core.firebase import get_firestore_client, is_firebase_active  # noqa: F401  (patch targets)
from ..utils.datetime_utils import current_iso_timestamp, parse_to_utc_datetime  # noqa: F401
from ..utils.logger import app_logger  # noqa: F401
from .firestore.common import *  # noqa: F401,F403  (public helpers and constants)
from .firestore.common import _first_present, _battery_fields, _json_default  # noqa: F401
from .firestore.local_schema import LocalSchemaMixin
from .firestore.device_enrichment import DeviceEnrichmentMixin
from .firestore.device_store import DeviceStoreMixin
from .firestore.telemetry_outbox import TelemetryOutboxMixin
from .firestore.history_import import HistoryImportMixin
from .firestore.location_queries import LocationQueryMixin
from .firestore.alert_journey_store import AlertJourneyStoreMixin

BASE_DIR = Path(__file__).resolve().parent.parent.parent
LOCAL_DB = BASE_DIR / "custody_watch.db"


class FirestoreService(
    LocalSchemaMixin,
    DeviceEnrichmentMixin,
    DeviceStoreMixin,
    TelemetryOutboxMixin,
    HistoryImportMixin,
    LocationQueryMixin,
    AlertJourneyStoreMixin,
):
    DEVICE_CACHE_TTL_SECONDS = 10
    DEVICES_CACHE_TTL_SECONDS = 30
    JOURNEY_CACHE_TTL_SECONDS = 30
    HISTORY_SYNC_INTERVAL_SECONDS = 120
    # While a device has an open approved-route journey its GPS must reach the route
    # monitor and geofence evaluator promptly, even if no page is polling history.
    ROUTE_JOURNEY_SYNC_INTERVAL_SECONDS = 15
    FIRESTORE_READ_RETRY_BASE_SECONDS = 5
    FIRESTORE_READ_RETRY_MAX_SECONDS = 300

    def __init__(self):
        self._firestore_history_sync_lock = threading.Lock()
        self._device_cache_lock = threading.RLock()
        self._device_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._devices_cache: Optional[Tuple[float, List[Dict[str, Any]]]] = None
        self._device_firestore_retry_at: Dict[str, float] = {}
        self._device_firestore_failures: Dict[str, int] = {}
        self._devices_firestore_retry_at = 0.0
        self._devices_firestore_failures = 0
        self._history_firestore_retry_at: Dict[str, float] = {}
        self._history_firestore_failures: Dict[str, int] = {}
        self._journey_cache_lock = threading.RLock()
        self._active_journey_cache: Dict[str, Tuple[float, Optional[Dict[str, Any]]]] = {}
        self._device_journeys_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self._sync_worker_lock = threading.Lock()
        self._sync_worker_stop = threading.Event()
        self._sync_worker_thread: Optional[threading.Thread] = None
        self._init_local_db()

    def _cached_device(
        self, device_id: str, allow_expired: bool = False
    ) -> Optional[Dict[str, Any]]:
        with self._device_cache_lock:
            cached = self._device_cache.get(device_id)
        if cached is None:
            return None
        if (
            allow_expired
            or time.monotonic() - cached[0] < self.DEVICE_CACHE_TTL_SECONDS
        ):
            return dict(cached[1])
        return None

    def _cache_device(self, device_id: str, device: Dict[str, Any]) -> None:
        with self._device_cache_lock:
            self._device_cache[device_id] = (time.monotonic(), dict(device))

    def _record_device_read_failure(self, device_id: str, is_quota_exceeded: bool = False):
        failures = self._device_firestore_failures.get(device_id, 0) + 1
        self._device_firestore_failures[device_id] = failures
        if is_quota_exceeded:
            delay = self.FIRESTORE_READ_RETRY_MAX_SECONDS
        else:
            delay = min(
                self.FIRESTORE_READ_RETRY_BASE_SECONDS * (2 ** min(failures - 1, 6)),
                self.FIRESTORE_READ_RETRY_MAX_SECONDS
            )
        self._device_firestore_retry_at[device_id] = time.monotonic() + delay

    def _invalidate_device_caches(self, device_id: Optional[str] = None) -> None:
        with self._device_cache_lock:
            if device_id is None:
                self._device_cache.clear()
            else:
                self._device_cache.pop(device_id, None)
            self._devices_cache = None


firestore_service = FirestoreService()
