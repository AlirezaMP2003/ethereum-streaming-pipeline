import unittest

from blockchain.canonical import (
    canonical_json_bytes,
    calculate_sha256,
    parse_strict_json,
)


class CanonicalJSONTests(unittest.TestCase):

    def test_key_order_independence(self):

        first = {
            "a": 1,
            "b": 2,
        }

        second = {
            "b": 2,
            "a": 1,
        }

        self.assertEqual(
            calculate_sha256(first),
            calculate_sha256(second),
        )

    def test_expected_canonical_json(self):

        payload = {
            "b": 2,
            "a": 1,
        }

        self.assertEqual(
            canonical_json_bytes(payload),
            b'{"a":1,"b":2}',
        )

    def test_known_sha256_digest(self):

        payload = {
            "a": 1,
            "b": 2,
        }

        expected = (
            "43258cff783fe7036d8a43033f830adfc"
            "60ec037382473548ac742b888292777"
        )

        self.assertEqual(
            calculate_sha256(payload).hex(),
            expected,
        )

    def test_sha256_length(self):

        digest = calculate_sha256({
            "tx_count": 239,
        })

        self.assertEqual(
            len(digest),
            32,
        )

    def test_payload_change_changes_hash(self):

        original = {
            "tx_count": 239,
        }

        modified = {
            "tx_count": 240,
        }

        self.assertNotEqual(
            calculate_sha256(original),
            calculate_sha256(modified),
        )

    def test_nested_key_order(self):

        first = {
            "metrics": {
                "count": 10,
                "value": "1000",
            }
        }

        second = {
            "metrics": {
                "value": "1000",
                "count": 10,
            }
        }

        self.assertEqual(
            calculate_sha256(first),
            calculate_sha256(second),
        )

    def test_unicode_encoding(self):

        payload = {
            "label": "تراکنش",
        }

        self.assertEqual(
            canonical_json_bytes(payload),
            '{"label":"تراکنش"}'.encode("utf-8"),
        )

    def test_nan_rejected(self):

        with self.assertRaises(ValueError):

            canonical_json_bytes({
                "value": float("nan"),
            })

    def test_duplicate_json_keys_rejected(self):

        with self.assertRaises(ValueError):

            parse_strict_json(
                '{"value":10,"value":20}'
            )

    def test_large_wei_value_preserved(self):

        payload = {
            "value": "66414838338368393704",
        }

        self.assertEqual(
            canonical_json_bytes(payload),
            b'{"value":"66414838338368393704"}',
        )


if __name__ == "__main__":
    unittest.main()