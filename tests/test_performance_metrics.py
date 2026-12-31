import unittest

from scripts.measure_performance import (
    percentile,
    latency_statistics,
    measure_spark_throughput,
)


class PerformanceMetricsTests(unittest.TestCase):

    def test_p95_nearest_rank(self):

        self.assertEqual(
            percentile(list(range(1, 101)), 95),
            95,
        )

    def test_latency_statistics(self):

        result = latency_statistics(
            [1, 2, 3, 4]
        )

        self.assertEqual(result["samples"], 4)

        self.assertEqual(
            result["mean_seconds"], 2.5
        )

        self.assertEqual(
            result["p95_seconds"], 4
        )

    def test_negative_latency_rejected(self):

        with self.assertRaises(ValueError):

            latency_statistics([-1, 2, 3])

    def test_empty_latency_rejected(self):

        with self.assertRaises(ValueError):

            latency_statistics([])

    def test_spark_throughput(self):

        execution = {
            "input_records": 1000,
            "duration_seconds": 10,
            "trigger_metrics": [
                {
                    "batch_id": 0,
                    "input_records": 400,
                    "trigger_execution_ms": 1000,
                },
                {
                    "batch_id": 1,
                    "input_records": 600,
                    "trigger_execution_ms": 2000,
                },
                {
                    "batch_id": 2,
                    "input_records": 0,
                    "trigger_execution_ms": 500,
                },
            ],
        }

        result = measure_spark_throughput(
            execution
        )

        self.assertEqual(
            result["active_batches"], 2
        )

        self.assertEqual(
            result["active_processing_seconds"],
            3,
        )

        self.assertAlmostEqual(
            result["spark_throughput"],
            333.3333,
            places=4,
        )

        self.assertEqual(
            result["spark_overall_rate"], 100
        )

    def test_progress_count_mismatch(self):

        execution = {
            "input_records": 100,
            "duration_seconds": 5,
            "trigger_metrics": [
                {
                    "batch_id": 0,
                    "input_records": 50,
                    "trigger_execution_ms": 1000,
                },
            ],
        }

        with self.assertRaises(RuntimeError):

            measure_spark_throughput(
                execution
            )


if __name__ == "__main__":

    unittest.main()