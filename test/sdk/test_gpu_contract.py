# SPDX-License-Identifier: Apache-2.0
import base64
from dataclasses import replace
import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

from etrace_flight_recorder import Collective, EventSender


def identity(kind, value, generation=3):
    return dict(kind=kind, opaque_id=base64.b64encode(value.encode()).decode(),
                generation=str(generation), scope="node")


def binding(i):
    return dict(local_rank=i, global_rank=i+1, process=identity("process", f"proc{i}"),
                device=identity("gpu", f"{i:032x}", 4), valid_from_ns="1", valid_until_ns="10000")


class ContractTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.path = str(self.base / "facts")
        self.caps = Path(self.path + ".capabilities")
        self.registration = self.base / "membership"
        env = patch.dict(os.environ, ETRACE_FACT_SOCKET=self.path, ETRACE_MEMBERSHIP_FILE=str(self.registration))
        env.start()
        self.addCleanup(env.stop)
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(self.server.close)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 262144)
        self.server.bind(self.path)
        self.server.settimeout(1)

    def sender(self):
        return EventSender(self.path, job_id="job", host_id="node", clock_error_ns=0)

    def read(self):
        data = self.server.recv(65537)
        self.assertLessEqual(len(data), 65536)
        if os.environ.get("ETRACE_PROTO_TEST"):
            from causality.v1.events_pb2 import Event
            from google.protobuf.json_format import Parse
            Parse(data, Event())
        return json.loads(data)

    def test_unnegotiated_large_group_reports_unsupported_without_truncation(self):
        op = Collective("dp", 9, 0, 1, list(range(1, 4098)), "all_reduce", 8, "float32", 32)
        with self.sender() as sender:
            self.assertFalse(sender.emit(op, "DEVICE_READY", 50))
            self.assertEqual(sender.unsupported_contract, 1)
            self.assertEqual(sender.sequence, 0)
            with self.assertRaises(ValueError):
                sender.emit(op, True)
            self.assertEqual(sender.invalid, 1)

    def test_independent_progress_and_transport_require_explicit_bindings(self):
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        device = "2"*32
        inventory = self.base / "device"
        inventory.write_text(json.dumps(dict(job_id="job", host_id="node",
                                             devices=[dict(uuid=device,generation=3)])))
        with patch.dict(os.environ, ETRACE_DEVICE_MAP_FILE=str(inventory)):
            del os.environ["ETRACE_MEMBERSHIP_FILE"]
            op = Collective("dp", 9, 0, 1, (0,1), "point_to_point", 8, "float32", 32,
                            "torch_pg:p2p:0:1", direction="0->1", device_uuid=device, attempt=1, channel=2, segment=5)
            with self.sender() as sender:
                self.assertTrue(sender.emit(op,"DEVICE_COMPLETE",100,outcome="SATISFIED",
                                            measured_service=(80,90),transport=("transfer-95",3)))
                service, done = self.read(),self.read()
                self.assertEqual(service["execution"]["kind"],"RESOURCE_SERVICE")
                self.assertEqual(done["collective"]["progress_service"],service["id"])
                self.assertEqual(done["collective"]["transport_id"],"transfer-95")
                self.assertEqual(done["collective"]["attempt"],1)
                self.assertEqual(service["resources"][1],done["resources"][1])
                with self.assertRaises(ValueError):
                    sender.emit(op,"DEVICE_COMPLETE",100,outcome="SATISFIED",measured_service=(80,110))
                with self.assertRaises(ValueError):
                    sender.emit(op,"HOST_ARRIVAL",100,transport=("transfer-95",3))

    def test_protocol_callbacks_bind_one_exact_receiver_completion(self):
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        device = "3"*32
        inventory = self.base / "device"
        inventory.write_text(json.dumps(dict(job_id="job", host_id="node",
                                             devices=[dict(uuid=device, generation=4)])))
        path = self.base / "transport"
        segment = dict(group_uuid="dp", epoch=9, sequence_namespace="torch_pg:p2p:0:1", sequence=7,
                       rank=1, peer_rank=0, channel=2, segment=5, attempt=1, bytes=32,
                       transfer_id="wr-12", connection_epoch=9)
        doc = dict(job_id="job", host_id="node", segments=[segment])
        path.write_text(json.dumps(doc))
        with patch.dict(os.environ, ETRACE_DEVICE_MAP_FILE=str(inventory), ETRACE_TRANSPORT_MAP_FILE=str(path)):
            del os.environ["ETRACE_MEMBERSHIP_FILE"]
            op = Collective("dp", 9, 7, 1, (0, 1), "point_to_point", 8, "float32", 32,
                            "torch_pg:p2p:0:1", direction="0->1", device_uuid=device, attempt=1, channel=2, segment=5)
            with self.sender() as sender:
                sender.record_progress(op, 81, 92)
                self.assertTrue(sender.emit(op, "DEVICE_COMPLETE", 100, outcome="SATISFIED"))
                service, done = self.read(), self.read()
                self.assertEqual(done["collective"]["progress_service"], service["id"])
                self.assertEqual(done["collective"]["transport_id"], "wr-12")
                self.assertTrue(sender.emit(op, "DEVICE_COMPLETE", 100, outcome="SATISFIED"))
                second = self.read()["collective"]
                self.assertNotIn("progress_service", second)
                self.assertNotIn("transport_id", second)
                sender.record_progress(op, 81, 92)
                with self.assertRaises(ValueError):
                    sender.record_progress(op, 80, 94)
                self.assertTrue(sender.emit(op, "DEVICE_COMPLETE", 100, outcome="SATISFIED"))
                self.assertNotIn("progress_service", self.read()["collective"])
            doc["segments"].append(segment)
            path.write_text(json.dumps(doc))
            with self.assertRaises(ValueError):
                self.sender()

    def test_live_progress_markers_bind_exact_segment_and_attempt(self):
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        inventory = self.base / "device"
        device = "4"*32
        inventory.write_text(json.dumps(dict(job_id="job", host_id="node", devices=[dict(uuid=device, generation=2)])))
        with patch.dict(os.environ, ETRACE_DEVICE_MAP_FILE=str(inventory)):
            del os.environ["ETRACE_MEMBERSHIP_FILE"]
            op = Collective("dp", 9, 7, 1, (0, 1), "point_to_point", 8, "float32", 32,
                            "torch_pg:p2p:0:1", direction="0->1", device_uuid=device, attempt=1, channel=2, segment=5)
            with self.sender() as sender:
                self.assertTrue(hasattr(sender, "progress_marker"))
                sender.progress_marker(op, "BEGIN", 70, generation=4, completed_bytes=0)
                with self.assertRaises(ValueError):
                    sender.progress_marker(op, "END", 81, generation=5, completed_bytes=16)
                sender.progress_marker(op, "END", 82, generation=4, completed_bytes=16)
                sender.emit(op, "TRANSFER", 90, outcome="SATISFIED", segment_bytes=16)
                service, transfer = self.read(), self.read()
                self.assertEqual(transfer["collective"]["progress_service"], service["id"])
                self.assertEqual(transfer["collective"]["bytes"], 32)
                self.assertEqual(service["stamp"]["raw_ns"], 70)
                self.assertEqual(service["execution"]["end"]["raw_ns"], 82)
                with self.assertRaises(ValueError):
                    sender.progress_marker(op, "BEGIN", 92, generation=4, completed_bytes=0)
                with self.assertRaises(ValueError):
                    sender.emit(op, "DEVICE_COMPLETE", 95, outcome="SATISFIED", segment_bytes=16)

    def test_live_consumption_uses_the_receiver_fact_without_static_map(self):
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        del os.environ["ETRACE_MEMBERSHIP_FILE"]
        op = Collective("dp", 9, 7, 1, (0, 1), "point_to_point", 8, "float32", 32,
                        "torch_pg:p2p:0:1", direction="0->1", attempt=1, channel=2, segment=5)
        delivered = dict(transfer_id="wr-12", connection_epoch="7", channel=2, segment=5, bytes="16",
                         transport="RDMA", stage="REMOTE_CONSUME", proof="consumed", outcome="SATISFIED",
                         signaled=True, exclusive_cq=True, wr_generation="8", wr_id="0")
        event = dict(job_id="job", host_id="node", provider="etrace-transport", transfer_segment=delivered)
        with self.sender() as sender:
            self.assertTrue(hasattr(sender, "transport_consumed"))
            with self.assertRaises(ValueError):
                sender.transport_consumed(op, dict(event, host_id="remote"))
            with self.assertRaises(ValueError):
                sender.transport_consumed(op, dict(event, transfer_segment=dict(delivered, transport="SOCKET")))
            sender.transport_consumed(op, event)
            sender.emit(op, "TRANSFER", 95, outcome="SATISFIED", segment_bytes=16)
            done = self.read()
            self.assertEqual(done["collective"]["transport_id"], "wr-12")
            self.assertEqual(done["collective"]["bytes"], 32)
            self.assertIn("rdma_segment_bytes", [r["kind"] for r in done["resources"]])
            with self.assertRaises(ValueError):
                sender.transport_consumed(op, event)
                different = dict(delivered, transfer_id="wr-13", wr_generation="9")
                sender.transport_consumed(op, dict(event, transfer_segment=different))
                with self.assertRaises(ValueError):
                    sender.emit(replace(op, dtype="int32"), "TRANSFER", 99, outcome="SATISFIED", segment_bytes=16)

    def test_discontinuous_device_progress_binds_one_complete_byte_counter(self):
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        device = "4"*32
        inventory = self.base / "device"
        inventory.write_text(json.dumps(dict(job_id="job", host_id="node", devices=[dict(uuid=device, generation=2)])))
        op = Collective("dp", 9, 7, 1, (0, 1), "all_reduce", 8, "float32", 32, device_uuid=device)
        with patch.dict(os.environ, ETRACE_DEVICE_MAP_FILE=str(inventory), ETRACE_MEMBERSHIP_FILE=""), self.sender() as sender:
            for generation, begin, end, counter in ((1, 10, 15, 0), (2, 24, 27, 16)):
                sender.progress_marker(op, "BEGIN", begin, generation=generation, completed_bytes=counter)
                sender.progress_marker(op, "END", end, generation=generation, completed_bytes=counter + 16)
            self.assertTrue(sender.emit(op, "DEVICE_COMPLETE", 30, outcome="SATISFIED"))
            first, second, done = self.read(), self.read(), self.read()
            self.assertEqual(done["collective"]["progress_services"], [first["id"], second["id"]])
            self.assertNotIn("progress_service", done["collective"])
            self.assertEqual(first["resources"], second["resources"])
            self.assertIn(first["resources"][1], done["resources"])
            self.assertEqual(first["execution"]["end"]["raw_ns"], 15)
            self.assertEqual(second["stamp"]["raw_ns"], 24)
            sender.progress_marker(op, "BEGIN", 40, generation=3, completed_bytes=0)
            sender.progress_marker(op, "END", 41, generation=3, completed_bytes=16)
            with self.assertRaises(ValueError):
                sender.progress_marker(op, "BEGIN", 42, generation=4, completed_bytes=9)
            with self.assertRaises(ValueError):
                sender.emit(op, "DEVICE_COMPLETE", 43, outcome="SATISFIED")

    def test_capabilities_fail_closed(self):
        from etrace_capabilities import supports
        self.assertFalse(supports(33))
        for doc in ("[]", "}", '{"contract_revision":true,"payload_tags":[33]}',
                    '{"contract_revision":1,"payload_tags":[33.0]}', ' '*65537):
            self.caps.write_text(doc)
            self.assertFalse(supports(33))
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        self.assertTrue(supports(33))
        self.assertFalse(supports(32))
        self.assertFalse(supports(True))
        with patch.dict(os.environ, ETRACE_CAPABILITIES_FILE=str(self.base / "missing")):
            self.assertFalse(supports(33))

    def test_sharded_membership_one_publisher_and_no_retransmission(self):
        from etrace_membership import registrations
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        size = 4097
        members = list(range(1, size + 1))
        records = [binding(i) for i in range(size)]
        records[0]["process"] = identity("process", "p"*256)
        compiled = registrations("dp", 9, "RANK_GLOBAL", records[::-1])
        owner = next(compiled)
        other = next(compiled)
        self.assertEqual(owner["binding"]["local_rank"], 0)
        self.assertNotIn("chunks", other)
        chunks = owner["chunks"]
        self.assertGreaterEqual(len(chunks), 17)
        self.registration.write_text(json.dumps(dict(job_id="job", groups=[owner])))
        op = Collective("dp", 9, 0, 1, members, "all_reduce", 8, "float32", 32)
        rows = []
        def drain():
            for _ in range(len(chunks)+2):
                rows.append(self.read())
        listener = threading.Thread(target=drain, daemon=True)
        listener.start()
        with self.sender() as sender:
            self.assertTrue(sender.emit(op, "DEVICE_READY", 50))
            self.assertTrue(sender.emit(op, "DEVICE_COMPLETE", 100, outcome="SATISFIED"))
            self.assertEqual(sender.dropped, 0)
        listener.join(timeout=5)
        self.assertEqual(len(rows), len(chunks)+2)
        self.assertEqual([row["id"]["sequence"] for row in rows], list(range(1,len(rows)+1)))
        mappings = []
        for index, row in enumerate(rows[:-2]):
            chunk = row["group_membership"]
            self.assertEqual((chunk["chunk_index"],chunk["chunk_count"]), (index,len(chunks)))
            self.assertLessEqual(len(chunk["mappings"]), 256)
            mappings.extend(chunk["mappings"])
        self.assertEqual(mappings, records)
        for row in rows[-2:]:
            op = row["collective"]
            self.assertEqual(op["membership_ref"], owner["digest"])
            self.assertNotIn("members", op)
            self.assertEqual(op["device"], records[0]["device"])
            self.assertIn(records[0]["process"], row["resources"])
            self.assertEqual(op["rank_space"], "RANK_GLOBAL")
        self.registration.write_text(json.dumps(dict(job_id="job", groups=[other])))
        with self.sender() as sender:
            op = Collective("dp", 9, 0, 2, members, "all_reduce", 8, "float32", 32)
            self.assertTrue(sender.emit(op, "DEVICE_READY", 50))
            self.assertEqual(self.read()["collective"]["membership_ref"], owner["digest"])
            wrong = Collective("dp", 9, 0, 2, members[::-1], "all_reduce", 8, "float32", 32)
            self.assertFalse(sender.emit(wrong, "DEVICE_READY", 50))
            self.assertEqual(sender.invalid, 1)

    def test_mig_mapping_and_unmapped_partial_device(self):
        from dataclasses import replace
        op = Collective("dp", 9, 0, 0, [0, 2], "point_to_point", 8, "float32", 32,
                        device_uuid="2"*32, direction="0->2", sequence_namespace="torch_pg:p2p:0:2")
        with self.sender() as sender:
            self.assertTrue(sender.emit(op, "DEVICE_READY", 50))
            self.assertTrue(self.read()["collective"]["device"]["partial"])
        self.caps.write_text('{"contract_revision":1,"payload_tags":[33]}')
        catalog = self.base / "devices"
        catalog.write_text(json.dumps(dict(job_id="job", host_id="node", devices=[
            dict(uuid="2"*32, physical_uuid="1"*32, generation=3, physical_generation=9)])))
        with patch.dict(os.environ, ETRACE_DEVICE_MAP_FILE=str(catalog), ETRACE_MEMBERSHIP_FILE=""), self.sender() as sender:
            self.assertTrue(sender.emit(op, "DEVICE_READY", 50))
            row = self.read()
            c = row["collective"]
            self.assertEqual((c["role"],c["peer_rank"],c["src_rank"],c["dst_rank"]), ("SEND",2,0,2))
            self.assertEqual(c["device"]["kind"], "gpu_partition")
            self.assertEqual(c["device"]["generation"], 3)
            self.assertFalse(c["device"]["partial"])
            self.assertFalse(sender.emit(replace(op,direction="2->0"), "DEVICE_READY", 50))

    def test_membership_digest_and_bad_bindings(self):
        from etrace_membership import registrations
        records = [binding(i) for i in range(2)]
        compiled = next(registrations("dp", 9, "RANK_GLOBAL", records))
        if os.environ.get("ETRACE_PROTO_TEST"):
            from causality.v1.events_pb2 import GroupMembership
            from google.protobuf.json_format import ParseDict
            import hashlib
            value = ParseDict(dict(group_uuid="dp", epoch=9, rank_space="RANK_GLOBAL", count=2,
                                   mappings=records), GroupMembership())
            self.assertEqual(base64.b64decode(compiled["digest"]).decode(),
                             hashlib.sha256(value.SerializeToString()).hexdigest())
        for change in (dict(global_rank=1), dict(local_rank=0), dict(valid_until_ns=1),
                       dict(device=identity("gpu", "id", 0)), dict(process=identity("gpu","id"))):
            with self.assertRaises(ValueError):
                next(registrations("dp", 9, "RANK_GLOBAL", [records[0], records[1] | change]))
