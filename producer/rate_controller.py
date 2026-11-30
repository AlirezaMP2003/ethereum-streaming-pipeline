from dataclasses import dataclass
from math import isfinite
from time import monotonic, sleep
from typing import Callable


@dataclass(frozen=True)
class RateWaitResult:
    """Timing information for one rate-controlled slot."""

    requested_sleep_seconds: float
    elapsed_wait_seconds: float
    lateness_seconds: float
    scheduled_deadline: float
    resumed_at: float


class RateController:
    """
    Controls the maximum message scheduling rate.

    The first slot is available immediately.
    Subsequent slots are separated by 1 / rate_per_second.

    If the process wakes up late, the schedule is re-anchored
    to the actual wake-up time to prevent catch-up bursts.
    """

    def __init__(
        self,
        rate_per_second: float,
        clock: Callable[[], float] | None = None,
        sleeper: Callable[[float], None] | None = None,
    ):

        if isinstance(rate_per_second, bool):
            raise TypeError("Rate must be a positive number.")

        if not isinstance(rate_per_second, (int, float)):
            raise TypeError("Rate must be a positive number.")

        rate = float(rate_per_second)

        if not isfinite(rate) or rate <= 0:
            raise ValueError("Rate must be finite and greater than zero.")

        self._rate = rate
        self._interval = 1.0 / rate

        self._clock = clock if clock is not None else monotonic
        self._sleeper = sleeper if sleeper is not None else sleep

        self._next_deadline = self._clock()

    @property
    def rate_per_second(self) -> float:
        return self._rate

    @property
    def interval_seconds(self) -> float:
        return self._interval

    def wait(self) -> RateWaitResult:
        """
        Wait until the next permitted sending slot.

        Returns timing information for monitoring and testing.
        """

        started_at = self._clock()

        deadline = max(
            self._next_deadline,
            started_at,
        )

        requested_sleep = max(
            0.0,
            deadline - started_at,
        )

        # Recheck the clock after sleeping to avoid early wake-ups.
        while True:

            remaining = deadline - self._clock()

            if remaining <= 0:
                break

            self._sleeper(remaining)

        resumed_at = self._clock()

        elapsed_wait = max(
            0.0,
            resumed_at - started_at,
        )

        lateness = max(
            0.0,
            resumed_at - deadline,
        )

        # Re-anchor after waking up.
        # This prevents accumulated timing drift and catch-up bursts.
        self._next_deadline = (
            max(deadline, resumed_at) + self._interval
        )

        return RateWaitResult(
            requested_sleep_seconds=requested_sleep,
            elapsed_wait_seconds=elapsed_wait,
            lateness_seconds=lateness,
            scheduled_deadline=deadline,
            resumed_at=resumed_at,
        )
