import unittest

import matrix


class KernelMatrixTest(unittest.TestCase):
    def transcript(self, kernel="6.8"):
        cases = [f"[       OK ] {case} (1 ms)" for case in matrix.cases(kernel)]
        probes = [
            f"ETRACE_PROBE {name} active core/2 -"
            for name in matrix.REQUIRED | matrix.DEGRADABLE.keys()
        ]
        return cases + probes

    def test_only_515_excludes_dwarf_tests(self):
        self.assertEqual(matrix.gtest_filter("6.8"), "")
        self.assertEqual(
            matrix.gtest_filter("5.15"),
            "-Kernel.UserStackWithoutFramePointers:Kernel.GpuWaits",
        )
        matrix.verify("5.15", self.transcript("5.15"))
        with self.assertRaisesRegex(ValueError, "Kernel.GpuWaits"):
            matrix.verify("6.8", self.transcript("5.15"))
        with self.assertRaises(ValueError):
            matrix.gtest_filter("5.1")

    def test_requires_every_case_and_probe(self):
        matrix.verify("6.8", self.transcript())
        for missing in ("pthread_cond", "block_io", "tcp_socket", "LinuxKernel.CollectsReal", "vm_numa"):
            with self.subTest(missing=missing), self.assertRaisesRegex(ValueError, missing):
                matrix.verify("6.8", [s for s in self.transcript() if missing not in s])

    def test_mandatory_probe_never_degrades(self):
        for name in ("pthread_cond", "block_io", "pthread_rwlock", "pthread_spin"):
            lines = [s for s in self.transcript() if name not in s]
            lines.append(f"ETRACE_PROBE {name} unavailable core/2 attach_failed")
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                matrix.verify("6.8", lines)

    def test_degraded_state_requires_an_approved_reason(self):
        for group, approved in (
            ("vm_numa", "missing_do_numa_page"),
            ("nvidia_driver", "missing_nvidia_module"),
            ("gpu_uvm", "missing_nvidia_uvm"),
            ("kernel_lock", "missing_lock_contention_tracepoint"),
            ("rdma_verbs", "missing_ibverbs_library"),
        ):
            lines = [s for s in self.transcript() if f"ETRACE_PROBE {group} " not in s]
            prefix = f"ETRACE_PROBE {group} unavailable core/2 "
            matrix.verify("6.8", lines + [prefix + approved])
            for reason in ("-", "bpf_verifier_rejected", "attach_failed"):
                with self.subTest(group=group, reason=reason), self.assertRaisesRegex(ValueError, group):
                    matrix.verify("6.8", lines + [prefix + reason])

    def test_rejects_duplicate_unknown_inactive_and_malformed_rows(self):
        for row in (
            "ETRACE_PROBE sched_base active core/2 -",
            "ETRACE_PROBE new_group active core/2 -",
            "ETRACE_PROBE malformed",
        ):
            with self.subTest(row=row), self.assertRaises(ValueError):
                matrix.verify("6.8", self.transcript() + [row])
        lines = [s.replace("active", "inactive") for s in self.transcript()]
        with self.assertRaises(ValueError):
            matrix.verify("6.8", lines)

    def test_partial_spin_mode_is_explicit_and_scoped(self):
        lines = self.transcript()
        for name in ("pthread_spin", "pthread_cond"):
            changed = [s.replace("core/2", "core/2;spin-acquire-only") if name in s else s for s in lines]
            if name == "pthread_spin":
                matrix.verify("6.8", changed)
            else:
                with self.assertRaisesRegex(ValueError, name):
                    matrix.verify("6.8", changed)

    def test_fentry_trampoline_mode_is_explicit_and_scoped(self):
        lines = self.transcript()
        for name in (*matrix.TRAMPOLINE, "pthread_cond", "sched_base"):
            changed = [s.replace("core/2", "core/2;fentry") if name in s else s for s in lines]
            if name in matrix.TRAMPOLINE:
                matrix.verify("6.8", changed)
            else:
                with self.assertRaisesRegex(ValueError, name):
                    matrix.verify("6.8", changed)
