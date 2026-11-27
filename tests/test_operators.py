import unittest

from segment_delivery.operators import checksum, execute_stage, run_clean_pipeline


class OperatorTests(unittest.TestCase):
    def test_pipeline_is_deterministic(self):
        first = run_clean_pipeline("相同提示词 deterministic", work_units=1)
        second = run_clean_pipeline("相同提示词 deterministic", work_units=1)
        self.assertEqual([x["output_checksum"] for x in first], [x["output_checksum"] for x in second])
        self.assertEqual(len(first), 4)

    def test_envelope_checksum_self_consistent(self):
        envelope = execute_stage(0, {"prompt": "abc"}, work_units=0)
        expected = checksum({k: v for k, v in envelope.items() if k != "output_checksum"})
        self.assertEqual(envelope["output_checksum"], expected)

    def test_work_factor_changes_proof_but_not_purity_contract(self):
        small = execute_stage(0, {"prompt": "abc"}, work_units=0)
        large = execute_stage(0, {"prompt": "abc"}, work_units=2)
        self.assertNotEqual(small["payload"]["work"]["proof"], large["payload"]["work"]["proof"])


if __name__ == "__main__":
    unittest.main()
