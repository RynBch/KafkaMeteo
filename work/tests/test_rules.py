"""tests des seuils et des regles independantes de spark."""

import math
import unittest

from meteo.common import alert_level, observation, path_part


class RulesTest(unittest.TestCase):
    def test_wind_boundaries(self):
        # les valeurs aux bornes doivent rester dans le niveau intermediaire
        for value, expected in [(9.9, "level_0"), (10, "level_1"), (20, "level_1"), (20.1, "level_2")]:
            self.assertEqual(alert_level(value, 10, 20), expected)

    def test_heat_boundaries(self):
        for value, expected in [(24.9, "level_0"), (25, "level_1"), (35, "level_1"), (35.1, "level_2")]:
            self.assertEqual(alert_level(value, 25, 35), expected)

    def test_missing_is_not_normal(self):
        self.assertIsNone(alert_level(None, 10, 20))
        self.assertIsNone(alert_level(math.nan, 10, 20))

    def test_path_cannot_escape(self):
        self.assertNotIn("/", path_part("../../Paris"))
        self.assertNotIn("..", path_part("../France"))
        with self.assertRaises(ValueError):
            path_part("../..")

    def test_event_id_is_stable(self):
        loc = {"country": "France", "city": "Paris", "latitude": 48.85, "longitude": 2.35}
        first = observation(loc, "2025-01-01T10:00", {"temperature_2m": 10})
        second = observation(loc, "2025-01-01T10:00", {"temperature_2m": 10})
        self.assertEqual(first["event_id"], second["event_id"])
        self.assertTrue(first["event_time"].endswith("Z"))


if __name__ == "__main__":
    unittest.main()
