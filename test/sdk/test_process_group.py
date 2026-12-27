import json
import os
import socket
import tempfile
import time
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from etrace_flight_recorder import EventSender


class Boundary:
    def __init__(self):
        self.done = False
        self.cuda = SimpleNamespace(current_stream=lambda device: object(),
                                    Event=lambda: self,
                                    get_device_properties=lambda device: SimpleNamespace(uuid="GPU-abcd"))
        self.distributed = SimpleNamespace(get_rank=lambda: 0, get_process_group_ranks=lambda group: [0, 2],
                                           get_backend=lambda group: "nccl", all_reduce=lambda value, group: None,
                                           broadcast=lambda value, src, group: None,
                                           reduce=lambda value, dst, group: None,
                                           send=lambda value, dst, group: None)

    def record(self, stream):
        pass

    def query(self):
        return self.done


class GroupTests(unittest.TestCase):
    def setUp(self):
        self.torch = Boundary()
        self.tensor = SimpleNamespace(is_cuda=True, numel=lambda: 10, dtype="torch.float32",
                                      element_size=lambda: 4, device="cuda:0")
        self.modules = patch.dict("sys.modules", {"torch": self.torch})
        self.modules.start()
        self.addCleanup(self.modules.stop)
        from etrace_process_group import ProcessGroupTrace
        tmp = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(tmp.cleanup)
        path = os.path.join(tmp.name, "events")
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.socket.bind(path)
        self.socket.settimeout(1)
        self.addCleanup(self.socket.close)
        sender = EventSender(path, job_id="attempt", clock_error_ns=1000, host_monotonic=True)
        self.addCleanup(sender.close)
        self.trace = ProcessGroupTrace(sender, object(), group_uuid="dp", membership_epoch=1)

    def read(self):
        return json.loads(self.socket.recv(65536))

    def test_completion_requires_observed_marker(self):
        pending = self.trace.all_reduce(self.tensor, sequence=2)
        self.assertFalse(pending.poll())
        arrival = self.read()
        self.assertEqual(arrival["collective"]["phase"], "HOST_ARRIVAL")
        self.assertEqual(arrival["stamp"]["domain"], "monotonic")
        self.assertEqual(self.read()["collective"]["phase"], "ENQUEUED")
        self.torch.done = True
        self.assertTrue(pending.poll())
        self.assertTrue(pending.poll())
        ready, complete = self.read(), self.read()
        self.assertEqual(ready["collective"]["phase"], "DEVICE_READY")
        self.assertEqual(complete["collective"]["phase"], "DEVICE_COMPLETE")
        self.assertEqual(complete["collective"]["outcome"], "SATISFIED")
        self.assertEqual(len(complete["resources"]), 1)

    def test_send_binds_only_readiness(self):
        pending = self.trace.point_to_point(self.tensor, sequence=9, src=0, dst=2)
        self.torch.done = True
        self.assertTrue(pending.poll())
        arrival, enqueue, ready, complete = [self.read() for _ in range(4)]
        self.assertEqual(ready["resources"][1]["kind"], "collective_transfer")
        for fact in (arrival, enqueue, complete):
            self.assertEqual(len(fact["resources"]), 1)

    def test_error_propagates_without_success(self):
        def reject(*args, **kwargs):
            raise RuntimeError("backend error")
        self.torch.distributed.all_reduce = reject
        with self.assertRaises(RuntimeError):
            self.trace.all_reduce(self.tensor, sequence=4)
        arrival = self.read()
        self.assertEqual(arrival["collective"]["phase"], "HOST_ARRIVAL")
        self.assertEqual(arrival["stamp"]["domain"], "monotonic")
        self.assertEqual(self.read()["collective"]["outcome"], "ERROR")

    def test_broadcast_and_hardware_elapsed_time_tighten_bounds(self):
        class TimedEvent:
            def record(self, stream):
                pass

            def query(self):
                return True

            def elapsed_time(self, other):
                return 40.0

        self.torch.cuda.Event = lambda enable_timing=False: TimedEvent()
        pending = self.trace.broadcast(self.tensor, src=2, sequence=5)
        time.sleep(0.045)
        self.assertTrue(pending.poll())
        arrival, enqueue, ready, complete = [self.read() for _ in range(4)]
        self.assertTrue(ready["point_predecessors_complete"])
        self.assertTrue(complete["point_predecessors_complete"])
        self.assertEqual(complete["collective"]["operation"]["name"], "broadcast")
        self.assertEqual(complete["collective"]["operation"]["root"], 2)
        self.assertEqual(complete["collective"]["sequence_namespace"], "torch_pg:broadcast")
        self.assertLess(ready["stamp"]["uncertainty_ns"], 10_000_000)
        self.assertLess(complete["stamp"]["uncertainty_ns"], 10_000_000)
        self.assertGreaterEqual(complete["stamp"]["normalized_ns"] - ready["stamp"]["normalized_ns"], 35_000_000)
