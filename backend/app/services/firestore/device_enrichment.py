"""Builds the API view of a device: verified location choice, GPS status, vitals."""

import math
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
from .common import (
    GPS_FIX_MAX_AGE_SECONDS,
    _first_present,
    _battery_fields,
    parse_iso_timestamp,
    is_newer_timestamp,
    valid_coordinate_pair,
)


class DeviceEnrichmentMixin:
    """Builds the API view of a device: verified location choice, GPS status, vitals."""

    @staticmethod
    def _latest_section(device: Dict[str, Any], key: str) -> Dict[str, Any]:
        latest = device.get("latest")
        if not isinstance(latest, dict):
            return {}
        section = latest.get(key)
        return section if isinstance(section, dict) else {}

    @staticmethod
    def _location_telemetry_fields(record: Dict[str, Any]) -> Dict[str, Any]:
        speed = _first_present(record.get("speed_kmh"), record.get("speed"))
        heading = _first_present(
            record.get("heading"),
            record.get("bearing"),
            record.get("course"),
            record.get("direction_deg"),
        )
        accuracy = _first_present(
            record.get("accuracy_m"),
            record.get("horizontal_accuracy_m"),
            record.get("accuracy"),
        )
        try:
            accuracy = float(accuracy) if accuracy is not None else None
            if accuracy is not None and (not math.isfinite(accuracy) or accuracy < 0):
                accuracy = None
        except (TypeError, ValueError, OverflowError):
            accuracy = None
        return {
            "speed": speed,
            "speed_kmh": speed,
            "heading": heading,
            "bearing": heading,
            "accuracy_m": accuracy,
        }

    @classmethod
    def _device_location_candidates(cls, device: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Root, last_fix, and latest.* location-shaped dicts for enrichment/verification."""
        latest = device.get("latest") if isinstance(device.get("latest"), dict) else {}
        candidates: List[Dict[str, Any]] = [
            {
                "latitude": _first_present(
                    device.get("last_latitude"),
                    device.get("latitude"),
                    device.get("lat"),
                ),
                "longitude": _first_present(
                    device.get("last_longitude"),
                    device.get("longitude"),
                    device.get("lon"),
                    device.get("lng"),
                ),
                "gps_valid": device.get("gps_valid"),
                "gps_fix": device.get("gps_fix"),
                "gps_locked": device.get("gps_locked"),
                "gps_source": device.get("gps_source"),
                "gps_time": _first_present(
                    device.get("last_valid_gps_time"), device.get("gps_time")
                ),
                "timestamp": device.get("timestamp"),
                "at": device.get("at"),
                "location_time": device.get("location_time"),
                "last_valid_gps_time": device.get("last_valid_gps_time"),
                "received_at": _first_present(
                    device.get("received_at"), device.get("last_seen")
                ),
                "raw": device.get("raw"),
            }
        ]
        last_fix = device.get("last_fix")
        if isinstance(last_fix, dict):
            inherited = dict(last_fix)
            if inherited.get("gps_valid") is None and inherited.get("gps_fix") is None:
                inherited["gps_valid"] = device.get("gps_valid")
                inherited["gps_fix"] = device.get("gps_fix")
            if inherited.get("gps_source") is None:
                inherited["gps_source"] = device.get("gps_source")
            candidates.append(inherited)
        for key in ("location", "location_on_demand", "sos_alarm"):
            section = latest.get(key)
            if isinstance(section, dict):
                candidates.append(section)
        return candidates

    @classmethod
    def _best_verified_device_fix(
        cls, device_id: str, device: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        best: Optional[Dict[str, Any]] = None
        for candidate in cls._device_location_candidates(device):
            verified = cls._normalize_verified_fix(device_id, candidate)
            if verified is None:
                continue
            if best is None or is_newer_timestamp(
                verified["timestamp"], best.get("timestamp")
            ):
                best = verified
        return best

    @classmethod
    def _apply_device_vitals(cls, d: Dict[str, Any]) -> None:
        """Normalize fields written by the watch receiver into device-level aliases."""
        latest_status = cls._latest_section(d, "status")
        latest_location = cls._latest_section(d, "location")
        latest_hr = cls._latest_section(d, "heart_rate")
        latest_temp = cls._latest_section(d, "temperature")
        latest_bp = cls._latest_section(d, "blood_pressure")
        latest_o2 = cls._latest_section(d, "blood_oxygen")
        latest_glucose = cls._latest_section(d, "blood_glucose")
        latest_sleep = cls._latest_section(d, "sleep")
        latest_sleep_report = cls._latest_section(d, "sleep_report")
        latest_sleep_allday = cls._latest_section(d, "sleep_allday")

        batt = _first_present(
            d.get("battery_percent"),
            d.get("battery"),
            d.get("battery_level"),
            d.get("battery_pct"),
            d.get("batteryLevel"),
            d.get("battery_percentage"),
            latest_status.get("battery_percent"),
            latest_location.get("battery_percent"),
            d.get("charge"),
        )
        if batt is not None:
            try:
                b_int = int(float(batt))
                d.update(_battery_fields(b_int))
                d["battery_status"] = "normal" if b_int > 20 else "low"
            except (ValueError, TypeError):
                pass
        else:
            d.update(_battery_fields(None))
            d.pop("battery_status", None)

        steps = _first_present(
            d.get("steps"),
            latest_status.get("steps"),
            latest_location.get("steps"),
        )
        if steps is not None:
            try:
                d["steps"] = int(float(steps))
            except (ValueError, TypeError):
                d["steps"] = None
        else:
            d["steps"] = None

        heart_rate = _first_present(
            d.get("heart_rate"),
            latest_hr.get("heart_rate_bpm"),
        )
        if heart_rate is not None:
            try:
                d["heart_rate"] = int(float(heart_rate))
            except (ValueError, TypeError):
                d["heart_rate"] = None
        else:
            d["heart_rate"] = None
        hrv = _first_present(d.get("hrv"), latest_hr.get("hrv"))
        if hrv is not None:
            d["hrv"] = hrv

        temperature = _first_present(
            d.get("temperature"),
            latest_temp.get("temperature_c"),
        )
        if temperature is not None:
            d["temperature"] = temperature
            d["temperature_c"] = temperature

        blood_pressure = d.get("blood_pressure")
        if blood_pressure is None:
            systolic = latest_bp.get("systolic")
            diastolic = latest_bp.get("diastolic")
            if systolic is not None and diastolic is not None:
                blood_pressure = f"{systolic}/{diastolic}"
                d["systolic"] = systolic
                d["diastolic"] = diastolic
            elif latest_bp:
                blood_pressure = latest_bp
        if blood_pressure is not None:
            d["blood_pressure"] = blood_pressure

        blood_oxygen = _first_present(
            d.get("blood_oxygen"),
            d.get("spo2"),
            latest_o2.get("spo2_percent"),
        )
        if blood_oxygen is not None:
            d["blood_oxygen"] = blood_oxygen
            d["spo2"] = blood_oxygen
            d["spo2_percent"] = blood_oxygen

        glucose = _first_present(
            d.get("blood_glucose"),
            d.get("glucose_mmol_l"),
            latest_glucose.get("glucose_mmol_l"),
        )
        if glucose is not None:
            d["blood_glucose"] = glucose
            d["glucose_mmol_l"] = glucose

        sleep = d.get("sleep")
        if sleep is None and latest_sleep:
            sleep = latest_sleep
        if sleep:
            d["sleep"] = sleep
        for field, section in (
            ("sleep_report", latest_sleep_report),
            ("sleep_allday", latest_sleep_allday),
        ):
            if section:
                d[field] = section

        latest_status_fields = ("mileage_km",)
        latest_location_fields = (
            "altitude_m",
            "satellites",
            "signal_percent",
            "steps",
            "rolls",
            "alarms",
            "cell_mcc",
            "cell_mnc",
            "cells",
            "wifi",
            "nearby_wifi_count",
            "speed_kmh",
            "direction_deg",
        )
        for field in latest_status_fields:
            value = _first_present(d.get(field), latest_status.get(field))
            if value is not None:
                d[field] = value
        for field in latest_location_fields:
            value = _first_present(d.get(field), latest_location.get(field))
            if value is not None:
                d[field] = value
        if d.get("signal_percent") is not None:
            d["gsm_signal"] = d["signal_percent"]

    def _enrich_device_dict(self, d: Dict[str, Any]) -> Dict[str, Any]:
        """Calculates dynamic status, online state, and GPS status for a device."""
        now_dt = datetime.now(timezone.utc)
        dev_id = str(d.get("device_id") or d.get("id") or "")
        d["id"] = dev_id
        d["device_id"] = dev_id
        d["imei"] = dev_id

        last_seen = d.get("last_seen")
        received_dt = parse_iso_timestamp(last_seen)
        received_age = (
            (now_dt - received_dt).total_seconds()
            if received_dt is not None else None
        )
        is_online = received_age is not None and 0 <= received_age <= 600

        d["online"] = is_online
        d["status"] = "ONLINE" if is_online else "OFFLINE"
        d["last_packet_received"] = last_seen

        verified = self._best_verified_device_fix(dev_id, d)
        lat = None
        lon = None
        if verified is not None:
            lat = verified["latitude"]
            lon = verified["longitude"]
            if not d.get("last_valid_gps_time"):
                d["last_valid_gps_time"] = verified["timestamp"]
            if not d.get("gps_source"):
                d["gps_source"] = verified["gps_source"]
        else:
            for candidate in self._device_location_candidates(d):
                position = valid_coordinate_pair(
                    candidate.get("latitude", candidate.get("lat")),
                    candidate.get(
                        "longitude",
                        candidate.get("lon", candidate.get("lng")),
                    ),
                )
                if position is not None:
                    lat, lon = position
                    break

        d["last_latitude"] = lat
        d["last_longitude"] = lon
        d["latitude"] = lat
        d["longitude"] = lon
        d["lat"] = lat
        d["lon"] = lon
        d["lng"] = lon

        # GPS status is independent of packet/connection status.
        last_valid_gps_time = d.get("last_valid_gps_time")
        if last_valid_gps_time is None and verified is not None:
            last_valid_gps_time = verified["timestamp"]
            d["last_valid_gps_time"] = last_valid_gps_time
        fix_dt = parse_iso_timestamp(last_valid_gps_time)
        fix_age = (
            (now_dt - fix_dt).total_seconds()
            if fix_dt is not None else None
        )
        has_position = valid_coordinate_pair(lat, lon) is not None
        current_fix = (
            verified is not None
            and has_position
            and fix_age is not None
            and 0 <= fix_age <= GPS_FIX_MAX_AGE_SECONDS
        )
        if current_fix:
            gps_status = "GPS Locked"
        elif has_position and (
            (fix_age is not None and fix_age > GPS_FIX_MAX_AGE_SECONDS)
            or verified is not None
        ):
            gps_status = "Location Stale"
        else:
            gps_status = "No Fix"

        d["gps_valid"] = current_fix
        d["gps_fix"] = current_fix
        d["gps_locked"] = current_fix
        d["gps_status"] = gps_status

        self._apply_device_vitals(d)

        is_chg = bool(d.get("is_charging") or d.get("charging") or False)
        d["is_charging"] = is_chg
        d["charging"] = is_chg
        d["isCharging"] = is_chg
        d["charge_status"] = "charging" if is_chg else "discharging"

        # Direction / Heading
        h = float(
            d.get("heading")
            or d.get("bearing")
            or d.get("course")
            or d.get("direction_deg")
            or 0.0
        )
        d["heading"] = h
        d["bearing"] = h
        d["course"] = h
        d["direction"] = h
        d["direction_deg"] = h
        d["angle"] = h
        d["rotation"] = h

        spd = float(d.get("speed") or d.get("speed_kmh") or 0.0)
        d["speed"] = spd
        d["speed_kmh"] = spd

        return d
