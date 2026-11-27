import unittest

from segment_delivery.demo import run_demo


class EndToEndRecoveryTests(unittest.TestCase):
    def test_both_recovery_paths_through_real_processes(self):
        # Starts/stops an isolated coordinator and three worker processes.
        report = run_demo()
        self.assertTrue(report["ok"])
        self.assertEqual(report["early_consumed"]["req-0001"], [1, 2])
        self.assertEqual(report["late_consumed"]["req-0001"], [3, 4])
        self.assertEqual(report["late_consumed"]["req-0002"], [3, 4])


if __name__ == "__main__":
    unittest.main()
