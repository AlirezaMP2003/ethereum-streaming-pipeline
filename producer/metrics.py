from collections import Counter
from datetime import datetime, timezone
from math import isfinite
from time import monotonic


class ReplayMetrics:

    def __init__(self, target_rate, clock=None):

        if isinstance(target_rate, bool):
            raise TypeError("Target rate must be numeric.")

        if not isinstance(target_rate, (int, float)):
            raise TypeError("Target rate must be numeric.")

        if not isfinite(float(target_rate)) or target_rate <= 0:
            raise ValueError("Target rate must be positive and finite.")

        self.target_rate = float(target_rate)
        self.clock = clock if clock is not None else monotonic

        self.started_at = None
        self.finished_at = None

        self.started_at_utc = None
        self.finished_at_utc = None

        self.source_rows_scanned = 0
        self.messages_attempted = 0
        self.messages_delivered = 0
        self.delivery_failures = 0
        self.records_skipped = 0

        self.payload_bytes = 0

        self.skip_reasons = Counter()
        self.error_samples = []
        self.flush_errors = []

    def start(self):

        if self.started_at is not None:
            raise RuntimeError("Metrics already started.")

        self.started_at = self.clock()
        self.started_at_utc = datetime.now(
            timezone.utc
        ).isoformat()

    def record_source_row(self):

        self.source_rows_scanned += 1

    def record_attempt(self, payload_size):

        self.messages_attempted += 1
        self.payload_bytes += payload_size

    def record_delivery(self, err, msg=None):

        if err is None:
            self.messages_delivered += 1

        else:
            self.delivery_failures += 1
            self._add_error(err)

    def record_submission_failure(self, error):

        self.delivery_failures += 1
        self._add_error(error)

    def record_skipped(self, reason):

        self.records_skipped += 1
        self.skip_reasons[str(reason)] += 1

    def record_flush_error(self, error):

        self.flush_errors.append(str(error))

    def _add_error(self, error):

        if len(self.error_samples) < 20:
            self.error_samples.append(str(error))

    def finish(self):

        if self.started_at is None:
            raise RuntimeError("Metrics have not started.")

        if self.finished_at is not None:
            return

        self.finished_at = self.clock()

        self.finished_at_utc = datetime.now(
            timezone.utc
        ).isoformat()

    def summary(self):

        if self.started_at is None:
            raise RuntimeError("Metrics have not started.")

        end = (
            self.finished_at
            if self.finished_at is not None
            else self.clock()
        )

        duration = max(0.0, end - self.started_at)

        actual_rate = (
            self.messages_delivered / duration
            if duration > 0
            else 0.0
        )

        attempt_rate = (
            self.messages_attempted / duration
            if duration > 0
            else 0.0
        )

        deviation = (
            (actual_rate - self.target_rate)
            / self.target_rate * 100
        )

        success_percent = (
            self.messages_delivered
            / self.messages_attempted * 100
            if self.messages_attempted > 0
            else 0.0
        )

        pending = max(
            0,
            self.messages_attempted
            - self.messages_delivered
            - self.delivery_failures,
        )

        return {
            "target_rate_messages_per_second": self.target_rate,
            "source_rows_scanned": self.source_rows_scanned,
            "messages_attempted": self.messages_attempted,
            "messages_delivered": self.messages_delivered,
            "delivery_failures": self.delivery_failures,
            "pending_delivery_count": pending,
            "records_skipped": self.records_skipped,
            "payload_bytes_total": self.payload_bytes,
            "average_payload_bytes": (
                self.payload_bytes / self.messages_attempted
                if self.messages_attempted else 0
            ),
            "duration_seconds": round(duration, 6),
            "actual_rate_messages_per_second": round(actual_rate, 4),
            "attempt_rate_messages_per_second": round(attempt_rate, 4),
            "rate_deviation_percent": round(deviation, 4),
            "delivery_success_percent": round(success_percent, 4),
            "started_at_utc": self.started_at_utc,
            "finished_at_utc": self.finished_at_utc,
            "skip_reasons": dict(self.skip_reasons),
            "error_samples": self.error_samples,
            "flush_errors": self.flush_errors,
        }