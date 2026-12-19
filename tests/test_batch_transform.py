"""Requires local PySpark 3.5+ and Java; python -m unittest discover -s tests."""
import unittest
from pyspark.sql import SparkSession
from spark.batch_transform import transform

class BatchTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master('local[1]').appName('noise-fixture-test').getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_noise_filter_and_source_identifier(self):
        columns = ['Unique Key', 'Created Date', 'Closed Date', 'Complaint Type',
                   'Descriptor', 'Location Type', 'Incident Zip', 'Borough', 'City',
                   'Status', 'Open Data Channel Type']
        data = [
            ('1', '01/01/2024 12:00:00 PM', '01/02/2024 12:00:00 PM', 'Noise - Residential', 'Music', 'Residential', '10001', 'MANHATTAN', 'NEW YORK', 'Closed', 'ONLINE'),
            ('2', '01/01/2024 12:00:00 PM', '01/02/2024 12:00:00 PM', 'Other', 'Other', 'Street', '10001', 'MANHATTAN', 'NEW YORK', 'Closed', 'ONLINE'),
        ]
        rows = transform(self.spark.createDataFrame(data, columns)).collect()
        self.assertEqual([row.unique_key for row in rows], ['1'])
        self.assertIsNotNone(rows[0].created_date)

if __name__ == '__main__':
    unittest.main()
