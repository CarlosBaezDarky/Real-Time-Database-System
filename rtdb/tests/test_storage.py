"""
Pruebas unitarias para el módulo de almacenamiento
"""

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import unittest
import time
from storage import InMemoryStorage, TimestampedData, DataQuality


class TestTimestampedData(unittest.TestCase):
    def test_data_quality_good(self):
        current_us = 1000
        data = TimestampedData(
            sensor_id=1,
            value=25.5,
            timestamp_us=500,
            validity_interval_us=1000
        )
        
        quality = data.quality(current_us)
        self.assertEqual(quality, DataQuality.GOOD)
    
    def test_data_quality_stale(self):
        current_us = 2000
        data = TimestampedData(
            sensor_id=1,
            value=25.5,
            timestamp_us=500,
            validity_interval_us=1000
        )
        
        quality = data.quality(current_us)
        self.assertEqual(quality, DataQuality.STALE)
    
    def test_data_quality_invalid(self):
        current_us = 400
        data = TimestampedData(
            sensor_id=1,
            value=25.5,
            timestamp_us=500,
            validity_interval_us=1000
        )
        
        quality = data.quality(current_us)
        self.assertEqual(quality, DataQuality.INVALID)


class TestInMemoryStorage(unittest.TestCase):
    def setUp(self):
        self.storage = InMemoryStorage()
    
    def test_add_and_read_sensor(self):
        self.storage.add_sensor_reading(1, 25.5, validity_us=100000)
        
        value = self.storage.read_sensor(1)
        self.assertEqual(value, 25.5)
    
    def test_read_nonexistent_sensor(self):
        value = self.storage.read_sensor(999)
        self.assertIsNone(value)
    
    def test_multiple_readings(self):
        self.storage.add_sensor_reading(1, 25.5, validity_us=100000)
        self.storage.add_sensor_reading(1, 26.0, validity_us=100000)
        
        value = self.storage.read_sensor(1)
        self.assertEqual(value, 26.0)
    
    def test_get_stats(self):
        self.storage.add_sensor_reading(1, 25.5, validity_us=100000)
        self.storage.add_sensor_reading(2, 30.0, validity_us=100000)
        
        stats = self.storage.get_stats()
        self.assertEqual(stats["sensor_count"], 2)
        self.assertEqual(stats["pending_commands"], 0)


if __name__ == "__main__":
    unittest.main()