import os
import subprocess
import unittest
from unittest.mock import patch

import etrace_cupti_compat as compat
from etrace_process_group import ActivitySession


class CuptiCompatibility(unittest.TestCase):
    @patch("etrace_process_group.ctypes.CDLL")
    def test_timing_cannot_fall_back_or_open_coverage(self, load):
        session = ActivitySession("/v12.so", timing_only=True)
        with patch.dict("os.environ", ETRACE_COVERAGE_RECEIPT="/test/receipt"):
            with self.assertRaisesRegex(RuntimeError, "coverage receipt"):
                session.__enter__()
        load.return_value.etrace_activity_start_timing_v1.assert_not_called()
        del load.return_value.etrace_activity_start_timing_v1
        with patch.dict(os.environ):
            os.environ.pop("ETRACE_COVERAGE_RECEIPT", None)
            with self.assertRaisesRegex(RuntimeError, "does not support"):
                session.__enter__()
        load.return_value.etrace_activity_start.assert_not_called()

    @patch("etrace_process_group.ctypes.CDLL")
    def test_timing_lifecycle_and_forbidden_correlations(self, load):
        lib = load.return_value
        lib.etrace_activity_start_timing_v1.return_value = 0
        lib.etrace_activity_stop.return_value = 0
        lib.etrace_activity_dropped.return_value = 2
        with patch.dict(os.environ):
            os.environ.pop("ETRACE_COVERAGE_RECEIPT", None)
            with ActivitySession("/v12.so", timing_only=True) as session:
                with self.assertRaisesRegex(RuntimeError, "full CUPTI"):
                    session.enable_uvm()
                with self.assertRaisesRegex(RuntimeError, "full CUPTI"), session.prerequisite():
                    self.fail("timing session entered a causal scope")
        lib.etrace_activity_start_timing_v1.assert_called_once_with()
        lib.etrace_activity_start.assert_not_called()
        lib.etrace_activity_push.assert_not_called()
        lib.etrace_activity_stop.assert_called_once_with()
        self.assertEqual(session.dropped, 2)
        self.assertFalse(session.shutdown_error)

    @patch("etrace_process_group.ctypes.CDLL")
    def test_invalid_mode_fails_before_load(self, load):
        with self.assertRaises(ValueError):
            ActivitySession("/v12.so", timing_only="false")
        load.assert_not_called()

    def test_volta_and_mixed_visibility_require_12(self):
        for devices in ([70], [80, 70], [60, 75]):
            self.assertEqual(compat.select(13000, devices, {"13.0", "12.8"}), "12.8")
            with self.assertRaisesRegex(RuntimeError, "12.8"):
                compat.select(13000, devices, {"13.0"})

    def test_driver_and_complete_visible_set(self):
        self.assertEqual(compat.select(13000, [75, 90], {"12.8", "13.0"}), "13.0")
        self.assertEqual(compat.select(12080, [90], {"12.8", "13.0"}), "12.8")
        for driver, devices in ((12070, [80]), (13000, []), (13000, [0]), (13000, [True])):
            with self.assertRaises(RuntimeError):
                compat.select(driver, devices, {"12.8", "13.0"})

    @patch("etrace_process_group.ctypes.CDLL")
    @patch("etrace_cupti_compat.visible_devices", return_value=(13000, [70]))
    def test_runtime_abi_mismatch_does_not_start_or_retry(self, probe, load):
        load.return_value.cuptiGetVersion.return_value = 0
        with self.assertRaisesRegex(RuntimeError, "ABI mismatch"):
            ActivitySession.for_visible_devices({"12.8": "/v12.so", "13.0": "/v13.so"})
        load.assert_called_once_with("/v12.so")
        load.return_value.etrace_activity_start.assert_not_called()

    @patch("etrace_process_group.ctypes.CDLL")
    @patch("etrace_cupti_compat.visible_devices", return_value=(13000, [70]))
    def test_incompatible_adapter_never_loaded(self, probe, load):
        with self.assertRaisesRegex(RuntimeError, "12.8"):
            ActivitySession.for_visible_devices({"13.0": "/v13.so"})
        with self.assertRaisesRegex(ValueError, "absolute"):
            ActivitySession.for_visible_devices({"12.8": "relative.so"})
        load.assert_not_called()

    @patch("etrace_cupti_compat.subprocess.run")
    def test_probe_timeout_or_malformed_result_never_loads_an_adapter(self, run):
        run.side_effect = subprocess.TimeoutExpired("probe", 10)
        with self.assertRaises(RuntimeError):
            compat.visible_devices()
        run.side_effect = None
        run.return_value.stdout = b"invalid"
        with self.assertRaises(RuntimeError):
            compat.visible_devices()

    @patch("etrace_cupti_compat.subprocess.run")
    def test_injection_does_not_start_a_second_subscriber(self, run):
        with patch.dict("os.environ", CUDA_INJECTION64_PATH="/existing.so"):
            with self.assertRaises(RuntimeError):
                compat.visible_devices()
        run.assert_not_called()
