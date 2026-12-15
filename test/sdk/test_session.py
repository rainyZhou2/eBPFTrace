"""Exercise shared-library loading and the inactive session on a CPU-only host."""

import ctypes
import os
import unittest


@unittest.skipUnless(os.getenv("ETRACE_TEST_LIBRARY"), "optional CUPTI shared library unavailable")
class SessionTests(unittest.TestCase):
    def test_config_required_before_cupti_registration(self):
        library = ctypes.CDLL(os.environ["ETRACE_TEST_LIBRARY"])
        os.environ.pop("ETRACE_FACT_SOCKET", None)
        self.assertNotEqual(library.etrace_activity_start(), 0)
        self.assertNotEqual(library.etrace_activity_push(1), 0)
        self.assertNotEqual(library.etrace_activity_flush(), 0)
        self.assertNotEqual(library.etrace_activity_enable_uvm(0), 0)
        self.assertNotEqual(library.etrace_activity_enable_uvm(301), 0)
        self.assertEqual(library.etrace_activity_stop(), 0)


if __name__ == "__main__":
    unittest.main()
