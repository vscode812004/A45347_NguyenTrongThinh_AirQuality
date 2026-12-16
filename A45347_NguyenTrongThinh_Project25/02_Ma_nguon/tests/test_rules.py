import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from rules import is_gap, is_late, is_valid_reading, zone_status


class TestRules(unittest.TestCase):
    def test_valid_reading(self):
        self.assertTrue(is_valid_reading(35.0, 55.0, 28.0, 70.0))

    def test_negative_pm25_invalid(self):
        self.assertFalse(is_valid_reading(-1.0, 55.0, 28.0, 70.0))

    def test_humidity_over_100_invalid(self):
        self.assertFalse(is_valid_reading(35.0, 55.0, 28.0, 140.0))

    def test_alert_over_threshold(self):
        self.assertEqual(zone_status(63.7, 15), "ALERT")

    def test_exactly_50_is_not_alert(self):
        self.assertEqual(zone_status(50.0, 15), "NORMAL")

    def test_fewer_than_3_stations_insufficient(self):
        self.assertEqual(zone_status(90.0, 2), "INSUFFICIENT_DATA")

    def test_gap_over_15_minutes(self):
        self.assertTrue(is_gap(0, 25))
        self.assertFalse(is_gap(0, 15))

    def test_late_event(self):
        self.assertTrue(is_late(0, 45))
        self.assertFalse(is_late(0, 10))


if __name__ == "__main__":
    unittest.main()
