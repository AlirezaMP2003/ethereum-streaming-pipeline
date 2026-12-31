import unittest

from scripts.run_fault_tolerance_experiment import (
    deduplicate_results,
)


class FaultRecoveryTests(unittest.TestCase):

    def test_identical_duplicates_removed(self):

        item = {
            "key": "result-1",
            "payload": {
                "result_id": "result-1",
                "tx_count": 100,
            },
        }

        result = deduplicate_results(
            [item, item]
        )

        self.assertEqual(len(result), 1)

    def test_conflicting_duplicates_rejected(self):

        first = {
            "key": "result-1",
            "payload": {
                "result_id": "result-1",
                "tx_count": 100,
            },
        }

        second = {
            "key": "result-1",
            "payload": {
                "result_id": "result-1",
                "tx_count": 101,
            },
        }

        with self.assertRaises(RuntimeError):

            deduplicate_results(
                [first, second]
            )

    def test_incorrect_key_rejected(self):

        item = {
            "key": "wrong-key",
            "payload": {
                "result_id": "result-1",
            },
        }

        with self.assertRaises(RuntimeError):

            deduplicate_results([item])

    def test_distinct_results_preserved(self):

        records = [
            {
                "key": f"result-{index}",
                "payload": {
                    "result_id": f"result-{index}",
                },
            }
            for index in range(5)
        ]

        self.assertEqual(
            len(deduplicate_results(records)),
            5,
        )


if __name__ == "__main__":

    unittest.main()