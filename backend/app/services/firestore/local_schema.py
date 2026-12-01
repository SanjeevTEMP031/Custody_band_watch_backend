"""SQLite schema creation and additive migrations."""

import sqlite3
from ._core import _core


class LocalSchemaMixin:
    """SQLite schema creation and additive migrations."""

    def _init_local_db(self):
        """Prepares local SQLite tables for fallback persistence."""
        conn = sqlite3.connect(str(_core().LOCAL_DB))
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS devices (
                device_id TEXT PRIMARY KEY,
                maker TEXT,
                wearer_name TEXT,
                case_number TEXT,
                last_seen TEXT,
                battery INTEGER,
                steps INTEGER,
                heart_rate INTEGER,
                status TEXT,
                last_latitude REAL,
                last_longitude REAL,
                maps_url TEXT,
                gps_source TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS telemetry (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT,
                timestamp TEXT,
                received_at TEXT,
                gps_valid INTEGER,
                latitude REAL,
                longitude REAL,
                speed_kmh REAL,
                battery INTEGER,
                steps INTEGER,
                maps_url TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS firestore_telemetry_outbox (
                document_id TEXT PRIMARY KEY,
                device_id TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                queued_at REAL NOT NULL,
                last_error TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS firestore_device_outbox (
                device_id TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                queued_at REAL NOT NULL,
                last_error TEXT
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_firestore_telemetry_outbox_due
            ON firestore_telemetry_outbox(next_attempt_at, queued_at)
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS firestore_history_sync (
                device_id TEXT PRIMARY KEY,
                watermark TEXT,
                watermark_kind TEXT,
                checked_at REAL NOT NULL DEFAULT 0
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT,
                timestamp TEXT,
                alert_type TEXT,
                message TEXT,
                latitude REAL,
                longitude REAL,
                status TEXT,
                acknowledged_by TEXT,
                resolved_by TEXT,
                notes TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
                email TEXT PRIMARY KEY,
                password_hash TEXT,
                full_name TEXT,
                role TEXT,
                created_at TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS journeys (
                journey_id TEXT PRIMARY KEY,
                device_id TEXT,
                status TEXT,
                start_time TEXT,
                end_time TEXT,
                start_latitude REAL,
                start_longitude REAL,
                end_latitude REAL,
                end_longitude REAL,
                total_distance_km REAL,
                duration_seconds INTEGER,
                duration_formatted TEXT,
                points_count INTEGER,
                route_coordinates_json TEXT,
                created_at TEXT,
                updated_at TEXT
            )
        """)

        # Migration columns for devices
        existing_device_cols = [c[1] for c in cur.execute("PRAGMA table_info(devices)").fetchall()]
        for col in ["heading", "bearing", "course", "speed"]:
            if col not in existing_device_cols:
                try:
                    cur.execute(f"ALTER TABLE devices ADD COLUMN {col} REAL DEFAULT 0.0")
                except Exception:
                    pass
        for col in ["is_charging", "charging"]:
            if col not in existing_device_cols:
                try:
                    cur.execute(f"ALTER TABLE devices ADD COLUMN {col} INTEGER DEFAULT 0")
                except Exception:
                    pass
        for col in ["last_valid_gps_time", "gps_status", "satellites", "gsm_signal", "gps_source"]:
            if col not in existing_device_cols:
                try:
                    cur.execute(f"ALTER TABLE devices ADD COLUMN {col} TEXT")
                except Exception:
                    pass
        for col in ["gps_valid", "gps_fix", "gps_locked"]:
            if col not in existing_device_cols:
                try:
                    cur.execute(f"ALTER TABLE devices ADD COLUMN {col} INTEGER DEFAULT 0")
                except Exception:
                    pass

        # Migration columns for telemetry
        existing_telem_cols = [c[1] for c in cur.execute("PRAGMA table_info(telemetry)").fetchall()]
        for col in ["heading", "bearing", "course"]:
            if col not in existing_telem_cols:
                try:
                    cur.execute(f"ALTER TABLE telemetry ADD COLUMN {col} REAL DEFAULT 0.0")
                except Exception:
                    pass
        if "received_at" not in existing_telem_cols:
            cur.execute("ALTER TABLE telemetry ADD COLUMN received_at TEXT")
        for col in ["is_charging", "charging"]:
            if col not in existing_telem_cols:
                try:
                    cur.execute(f"ALTER TABLE telemetry ADD COLUMN {col} INTEGER DEFAULT 0")
                except Exception:
                    pass
        if "gps_source" not in existing_telem_cols:
            try:
                cur.execute("ALTER TABLE telemetry ADD COLUMN gps_source TEXT")
            except Exception:
                pass
        if "firestore_document_id" not in existing_telem_cols:
            try:
                cur.execute("ALTER TABLE telemetry ADD COLUMN firestore_document_id TEXT")
            except Exception:
                pass
        # Used by journey_service to tag telemetry with its journey; previously never
        # created, so fresh databases failed every process_unassigned_telemetry query.
        if "journey_id" not in existing_telem_cols:
            try:
                cur.execute("ALTER TABLE telemetry ADD COLUMN journey_id TEXT")
            except Exception:
                pass
        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_telemetry_firestore_document_id
            ON telemetry(firestore_document_id)
            WHERE firestore_document_id IS NOT NULL
        """)

        conn.commit()
        conn.close()
