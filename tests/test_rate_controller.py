import unittest
from producer.rate_controller import RateController


class FakeClock:

    def __init__(self, oversleep=0.0):

        self.current_time = 0.0
        self.oversleep = oversleep
        self.sleep_calls = []

    def monotonic(self):

        return self.current_time

    def sleep(self, seconds):

        self.sleep_calls.append(seconds)

        self.current_time += seconds + self.oversleep


class RateControllerTests(unittest.TestCase):

    def test_first_slot_is_immediate(self):

        clock = FakeClock()

        controller = RateController(
            100,
            clock=clock.monotonic,
            sleeper=clock.sleep,
        )

        result = controller.wait()

        self.assertEqual(
            result.requested_sleep_seconds,
            0.0,
        )

        self.assertEqual(
            clock.current_time,
            0.0,
        )

    def test_correct_interval_at_100_per_second(self):

        clock = FakeClock()

        controller = RateController(
            100,
            clock=clock.monotonic,
            sleeper=clock.sleep,
        )

        controller.wait()

        result = controller.wait()

        self.assertAlmostEqual(
            result.requested_sleep_seconds,
            0.01,
        )

        self.assertAlmostEqual(
            clock.current_time,
            0.01,
        )

    def test_correct_interval_at_500_per_second(self):

        clock = FakeClock()

        controller = RateController(
            500,
            clock=clock.monotonic,
            sleeper=clock.sleep,
        )

        controller.wait()

        result = controller.wait()

        self.assertAlmostEqual(
            result.requested_sleep_seconds,
            0.002,
        )

    def test_schedule_recovers_after_oversleep(self):

        clock = FakeClock(oversleep=0.05)

        controller = RateController(
            10,
            clock=clock.monotonic,
            sleeper=clock.sleep,
        )

        controller.wait()

        second = controller.wait()

        self.assertAlmostEqual(
            second.lateness_seconds,
            0.05,
        )

        # The next interval starts from actual wake-up time.
        third = controller.wait()

        self.assertAlmostEqual(
            third.requested_sleep_seconds,
            0.1,
        )

    def test_schedule_recovers_after_long_pause(self):

        clock = FakeClock()

        controller = RateController(
            10,
            clock=clock.monotonic,
            sleeper=clock.sleep,
        )

        controller.wait()

        # Simulate a long processing delay.
        clock.current_time += 2.0

        result = controller.wait()

        self.assertEqual(
            result.requested_sleep_seconds,
            0.0,
        )

        # No catch-up burst: next message waits a full interval.
        next_result = controller.wait()

        self.assertAlmostEqual(
            next_result.requested_sleep_seconds,
            0.1,
        )

    def test_invalid_rates(self):

        invalid_rates = [
            0,
            -1,
            float("inf"),
            float("-inf"),
            float("nan"),
        ]

        for rate in invalid_rates:

            with self.subTest(rate=rate):

                with self.assertRaises(ValueError):

                    RateController(rate)

    def test_boolean_rate_is_rejected(self):

        with self.assertRaises(TypeError):

            RateController(True)

    def test_non_numeric_rate_is_rejected(self):

        with self.assertRaises(TypeError):

            RateController("100")

    def test_rate_properties(self):

        controller = RateController(250)

        self.assertEqual(
            controller.rate_per_second,
            250.0,
        )

        self.assertAlmostEqual(
            controller.interval_seconds,
            0.004,
        )


if __name__ == "__main__":
    unittest.main()
