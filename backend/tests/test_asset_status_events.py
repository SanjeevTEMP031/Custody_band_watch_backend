"""
Asset status events raised by the route monitor during a journey:
at origin -> left origin -> in transit -> stopped 120 s -> in transit (resumed) ->
deviated from path -> reached destination -> at destination -> left destination.
Database / alert / websocket side effects are patched out.
"""
import math
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

from app.journeys import route_monitor as rm

LAT0, LON0 = 17.45, 78.38
M_PER_DEG_LAT = 111132.9
M_PER_DEG_LON = 111319.5 * math.cos(math.radians(LAT0))
T0 = datetime(2026, 11, 26, 10, 0, 0, tzinfo=timezone.utc)


def ll(x_m: float, y_m: float):
    return LAT0 + y_m / M_PER_DEG_LAT, LON0 + x_m / M_PER_DEG_LON


def geo(x_m: float, y_m: float):
    lat, lon = ll(x_m, y_m)
    return [lon, lat]


# Straight approved route 2 km east.
ROUTE = {"id": "r1", "route_name": "Main", "geometry": {"coordinates": [geo(0, 0), geo(1000, 0), geo(2000, 0)]}}


class AssetStatusEventTests(unittest.TestCase):
    def setUp(self):
        self.journey = {
            "journey_id": "J1", "device_id": "D1", "status": "ACTIVE",
            "route_corridor_meters": 75, "origin_name": "Depot", "destination_name": "Court",
        }
        self.alerts = []
        self.monitor = rm.RouteMonitor()

        def trigger_alert(**kwargs):
            self.alerts.append(kwargs)
            return kwargs

        def active_journey(_device_id):
            return self.journey if self.journey["status"] in ("ACTIVE", "SCHEDULED") else None

        def update(_jid, fields):
            self.journey.update(fields)
            return self.journey

        patches = [
            mock.patch.object(rm, "get_active_journey_for_device", side_effect=active_journey),
            mock.patch.object(rm, "get_selected_route_for_journey", return_value=ROUTE),
            mock.patch.object(rm, "update_journey_record", side_effect=update),
            mock.patch.object(rm, "record_journey_gps_point"),
            mock.patch.object(rm, "record_journey_event"),
            mock.patch.object(rm.alert_service, "trigger_alert", side_effect=trigger_alert),
            mock.patch.object(rm.alert_service, "resolve_active_alerts_by_type", return_value=[]),
            mock.patch.object(rm.ws_manager, "broadcast"),
            # Fixed "now" so the synthetic timestamps are never treated as future fixes.
            mock.patch.object(rm, "datetime", wraps=datetime),
        ]
        for patcher in patches:
            patcher.start()
            self.addCleanup(patcher.stop)
        rm.datetime.now = lambda tz=None: T0 + timedelta(hours=2)
        self.t = 0

    def fix(self, x, y, dt=20, speed=0.0):
        self.t += dt
        lat, lon = ll(x, y)
        ts = (T0 + timedelta(seconds=self.t)).isoformat().replace("+00:00", "Z")
        self.monitor.evaluate_gps_position("D1", lat, lon, ts, speed_kmh=speed)

    def types(self):
        return [alert["alert_type"] for alert in self.alerts]

    def test_full_journey_lifecycle(self):
        self.fix(0, 0)                       # at origin
        self.fix(40, 0)
        self.fix(300, 0)                     # outside origin (1)
        self.fix(450, 0)                     # outside origin (2) -> left origin + in transit
        self.fix(460, 5, dt=60)              # stationary...
        self.fix(455, 0, dt=60)              # ...130 s after anchor -> stopped
        self.fix(700, 0)                     # moving again -> in transit (resumed)
        self.fix(1000, 300)                  # off route (1)
        self.fix(1100, 320)                  # off route (2) -> deviation
        self.fix(1500, 0)
        self.fix(1950, 0)                    # inside destination radius -> reached
        self.fix(1990, 0)                    # confirmed -> at destination (journey completed)
        self.assertEqual(self.journey["status"], "COMPLETED")
        self.fix(2300, 0)                    # outside destination (1)
        self.fix(2500, 0)                    # outside destination (2) -> left destination

        self.assertEqual(self.types(), [
            "ASSET_AT_ORIGIN",
            "ASSET_LEFT_ORIGIN",
            "ASSET_IN_TRANSIT",
            "ASSET_STOPPED",
            "ASSET_IN_TRANSIT",
            "ROUTE_DEVIATION_ALERT",
            "ASSET_REACHED_DESTINATION",
            "ASSET_AT_DESTINATION",
            "ASSET_LEFT_DESTINATION",
        ])
        titles = {alert["alert_type"]: alert["title"] for alert in self.alerts}
        self.assertEqual(titles["ASSET_STOPPED"], "Asset Stopped for 120 Seconds")
        self.assertEqual(titles["ROUTE_DEVIATION_ALERT"], "Asset Deviated from Assigned Path")
        self.assertTrue(all(alert["journey_id"] == "J1" for alert in self.alerts))
        # Informational events are logged resolved; stop + deviation are open alarms.
        stopped = next(a for a in self.alerts if a["alert_type"] == "ASSET_STOPPED")
        self.assertTrue(stopped["requires_alarm"])
        self.assertEqual(stopped["initial_status"], "ACTIVE")
        at_origin = self.alerts[0]
        self.assertFalse(at_origin["requires_alarm"])
        self.assertEqual(at_origin["initial_status"], "RESOLVED")

    def test_short_pause_is_not_a_stop(self):
        self.fix(0, 0)
        self.fix(300, 0)
        self.fix(450, 0)
        self.fix(455, 0, dt=60)
        self.fix(452, 3, dt=50)              # 110 s stationary: below threshold
        self.fix(800, 0)
        self.assertNotIn("ASSET_STOPPED", self.types())

    def test_no_left_origin_when_never_seen_at_origin(self):
        self.fix(600, 0)
        self.fix(800, 0)
        self.fix(1000, 0)
        self.assertNotIn("ASSET_AT_ORIGIN", self.types())
        self.assertNotIn("ASSET_LEFT_ORIGIN", self.types())
        self.assertIn("ASSET_IN_TRANSIT", self.types())


if __name__ == "__main__":
    unittest.main()
