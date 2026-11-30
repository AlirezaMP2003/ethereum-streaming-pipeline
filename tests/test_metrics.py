import unittest

from producer.metrics import ReplayMetrics


class FakeClock:

    def __init__(self):
        self.value = 0.0

    def __call__(self):
        return self.value

    def advance(self, seconds):
        self.value += seconds


class ReplayMetricsTests(unittest.TestCase):

    def setUp(self):

        self.clock = FakeClock()

        self.metrics = ReplayMetrics(
            target_rate=100,
            clock=self.clock,
        )

        self.metrics.start()

    def test_actual_rate_calculation(self):

        for _ in range(200):

            self.metrics.record_attempt(100)
            self.metrics.record_delivery(None)

        self.clock.advance(2)
        self.metrics.finish()

        result = self.metrics.summary()

        self.assertEqual(
            result["messages_delivered"],
            200,
        )

        self.assertEqual(
            result["duration_seconds"],
            2,
        )

        self.assertEqual(
            result["actual_rate_messages_per_second"],
            100,
        )

    def test_delivery_failure(self):

        self.metrics.record_attempt(100)
        self.metrics.record_delivery("Kafka error")

        self.clock.advance(1)
        self.metrics.finish()

        result = self.metrics.summary()

        self.assertEqual(result["delivery_failures"], 1)
        self.assertEqual(result["messages_delivered"], 0)

    def test_skipped_records(self):

        self.metrics.record_skipped("Missing hash")
        self.metrics.record_skipped("Missing hash")
        self.metrics.record_skipped("Invalid timestamp")

        result = self.metrics.summary()

        self.assertEqual(result["records_skipped"], 3)

        self.assertEqual(
            result["skip_reasons"]["Missing hash"],
            2,
        )

    def test_pending_delivery_count(self):

        self.metrics.record_attempt(100)
        self.metrics.record_attempt(200)
        self.metrics.record_delivery(None)

        self.clock.advance(1)
        self.metrics.finish()

        result = self.metrics.summary()

        self.assertEqual(
            result["pending_delivery_count"],
            1,
        )

    def test_average_payload_size(self):

        self.metrics.record_attempt(100)
        self.metrics.record_attempt(300)

        result = self.metrics.summary()

        self.assertEqual(
            result["average_payload_bytes"],
            200,
        )

    def test_invalid_target_rate(self):

        with self.assertRaises(ValueError):
            ReplayMetrics(0)

        with self.assertRaises(ValueError):
            ReplayMetrics(float("nan"))


if __name__ == "__main__":
    unittest.main()