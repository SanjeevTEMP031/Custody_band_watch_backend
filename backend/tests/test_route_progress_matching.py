"""
Progress-aware route matching: a shortcut that passes beside parts of the approved route
(within the corridor of the whole line) must still be detected as a deviation.
Pure geometry — no database.
"""
import math
import unittest

from app.journeys.route_monitor import (
    calculate_perpendicular_distance_to_route,
    match_route_progress,
)

LAT0, LON0 = 17.5, 78.38
M_PER_DEG_LAT = 111132.9
M_PER_DEG_LON = 111319.5 * math.cos(math.radians(LAT0))
CORRIDOR = 75.0


def ll(x_m: float, y_m: float):
    """(lat, lon) for a point x metres east / y metres north of the origin."""
    return LAT0 + y_m / M_PER_DEG_LAT, LON0 + x_m / M_PER_DEG_LON


def geo(x_m: float, y_m: float):
    lat, lon = ll(x_m, y_m)
    return [lon, lat]


# Approved route: start at origin, a narrow loop south (legs 120 m apart), back north, then west.
#   (0,0) -> (0,-300) -> (-120,-300) -> (-120,0) -> (-420,0)
ROUTE = [geo(0, 0), geo(0, -300), geo(-120, -300), geo(-120, 0), geo(-420, 0)]


def run(points_xy):
    """Feeds fixes in order like the route monitor; returns per-fix (distance, on_route)."""
    progress = None
    deviation_active = False
    outside = 0
    prev = None
    results = []
    run.ever_deviated = False
    for x, y in points_xy:
        lat, lon = ll(x, y)
        moved = 0.0 if prev is None else math.hypot(x - prev[0], y - prev[1])
        dist, along = match_route_progress(lat, lon, ROUTE, progress, moved, CORRIDOR, deviation_active)
        on_route = dist <= CORRIDOR
        if on_route and along is not None:
            progress = along if progress is None else max(progress, along)
            outside = 0
            deviation_active = False
        else:
            outside += 1
            if outside >= 2:
                deviation_active = True
                run.ever_deviated = True
        results.append((dist, on_route))
        prev = (x, y)
    return results, deviation_active


class RouteProgressMatchingTests(unittest.TestCase):
    def test_shortcut_past_loop_is_a_deviation(self):
        # Device skips the loop and drives straight west along y=0.
        shortcut = [(0, 0), (-50, 0), (-100, 0), (-150, 0), (-200, 0), (-250, 0)]
        # The old whole-line check calls every one of these fixes "on route" (within 75 m of some leg).
        for x, y in shortcut:
            lat, lon = ll(x, y)
            self.assertLessEqual(calculate_perpendicular_distance_to_route(lat, lon, ROUTE), CORRIDOR)
        results, _ = run(shortcut)
        # Confirmed (2 consecutive off-route fixes) while skipping the loop...
        self.assertTrue(run.ever_deviated, results)
        self.assertEqual([on for _, on in results[2:4]], [False, False])
        # ...then reaching the route's final west leg counts as rejoining it.
        self.assertTrue(results[-1][1])

    def test_following_the_approved_loop_stays_on_route(self):
        loop = (
            [(0, -y) for y in range(0, 301, 50)] +
            [(-x, -300) for x in range(50, 121, 35)] +
            [(-120, -300 + y) for y in range(50, 301, 50)] +
            [(-120 - x, 0) for x in range(50, 301, 50)]
        )
        results, deviation_active = run(loop)
        self.assertFalse(deviation_active)
        self.assertFalse(run.ever_deviated)
        self.assertTrue(all(on for _, on in results), results)

    def test_rejoining_later_part_of_route_clears_deviation(self):
        path = [(0, 0), (-50, 0), (-150, 0), (-200, 0), (-300, 0), (-350, 0)]
        results, deviation_active = run(path)
        # Off route while skipping the loop, then the west leg is accepted as a rejoin.
        self.assertFalse(results[2][1])
        self.assertTrue(results[-1][1])
        self.assertFalse(deviation_active)

    def test_first_fix_mid_route_is_matched_globally(self):
        lat, lon = ll(-300, 5)
        dist, along = match_route_progress(lat, lon, ROUTE, None, 0.0, CORRIDOR, False)
        self.assertLessEqual(dist, CORRIDOR)
        self.assertGreater(along, 700)


if __name__ == "__main__":
    unittest.main()
