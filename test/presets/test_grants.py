# SPDX-License-Identifier: Apache-2.0
import json
import os
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from scripts.presets import grant_store
from scripts.presets.allocation import Inventory, RESOURCES, SECOND, grant, select
from scripts.presets.grant_store import issue, read


def workload(clusters=1, hosts=128, tenants=2, slots=4):
    def resources(size):
        return {key: size for key in RESOURCES}
    start = time.time_ns()
    policy = dict(schema="etrace.static-grants/v1", authority="ops", topology_version=5, allocation_epoch=1,
                  not_before_ns=start, not_after_ns=start + 60 * SECOND, max_ttl_seconds=20,
                  clock_error_ns=1000000, slots=slots * clusters, resource_vector=resources(100 * slots * clusters),
                  clusters=[], bindings=[], domain_limits={})
    requests = []
    for site in range(clusters):
        cluster = "cluster-" + str(site)
        policy["clusters"].append(dict(site=cluster, cluster_uid=cluster, slots=slots, tenant_slots=2,
                                       rack_slots=2, resource_vector=resources(100 * slots)))
        for i in range(hosts):
            name = f"host-{site}-{i:05d}"
            row = dict(binding_id=name, host_id=name, boot_id="boot-" + name, tenant="t" + str(i % tenants),
                       job_id="j-" + cluster, job_attempt="a", cluster_uid=cluster, target_pid=200,
                       binding_generation=1, process_birth=10000, domains=[], resource_vector=resources(100),
                       rack="r" + str(i // 25))
            policy["bindings"].append(row)
            requests.append(dict(request_id=name, binding_id=name, cause_family="disk", time_bucket=33))
    return policy, requests


class GrantTests(unittest.TestCase):
    def test_storm_and_repeated_requests(self):
        p, requests = workload(20, 500)
        inventory = Inventory(p)
        selected, _, audit = select(inventory, requests * 2)
        self.assertEqual(audit["duplicates"], 10000)
        self.assertEqual(len(selected), 80)
        self.assertEqual(len({r["host_id"] for r in selected}), 80)
        self.assertEqual(max(Counter(r["cluster_uid"] for r in selected).values()), 4)
        self.assertLessEqual(max(Counter((r["cluster_uid"], r["rack"]) for r in selected).values()), 2)
        self.assertEqual(select(inventory, requests[::-1])[0], selected)
        self.assertEqual(len(select(inventory, requests[:1] * 1000)[0]), 1)

    def test_rack_unknown_domain_job_and_shared_risks(self):
        for hosts, tenants, limit in ((25, 2, 2), (19, 1, 1), (128, 1, 2)):
            p, requests = workload(hosts=hosts, tenants=tenants)
            self.assertEqual(len(select(Inventory(p), requests)[0]), limit)
        p, requests = workload()
        for row in p["bindings"]:
            row.pop("rack")
        self.assertEqual(len(select(Inventory(p), requests)[0]), 1)
        p["domain_limits"] = dict(power=1, cooling=2)
        for i, row in enumerate(p["bindings"]):
            row.update(rack="r" + str(i), domains=["power", "cooling"])
        self.assertEqual(len(select(Inventory(p), requests)[0]), 1)

    def test_weighted_rounds_and_aging(self):
        p, requests = workload(hosts=50, slots=3)
        p["weights"] = {"t1": 2}
        chosen, waiting, _ = select(Inventory(p), requests)
        self.assertEqual(Counter(r["tenant"] for r in chosen), {"t1": 2, "t0": 1})
        again = select(Inventory(p), requests, waiting)[0]
        self.assertFalse({r["host_id"] for r in chosen} & {r["host_id"] for r in again})

    def test_controls_and_merged_trigger_references(self):
        p, requests = workload(hosts=100, tenants=1)
        p["bindings"][25]["role"] = "control"
        p["bindings"][1]["role"] = "control"
        requests.append(dict(requests[0], request_id="other"))
        chosen, _, audit = select(Inventory(p), requests)
        self.assertEqual([x["role"] for x in chosen], ["affected", "control"])
        self.assertNotEqual(chosen[0]["rack"], chosen[1]["rack"])
        self.assertEqual(audit["groups"][0]["targets"][requests[0]["binding_id"]][-1], "other")
        p["domain_limits"] = {"shared": 2}
        for i in (0, 25):
            p["bindings"][i]["domains"] = ["shared"]
        self.assertNotIn("control", [x["role"] for x in select(Inventory(p), requests)[0]])
        p["bindings"][25]["domains"] = []
        requests[25]["time_bucket"] += 1
        self.assertNotIn("control", [x["role"] for x in select(Inventory(p), requests)[0]])

    def test_caps_rollback_and_scope_validation(self):
        p, requests = workload()
        p["bindings"][0]["resource_vector"]["cpu_millis"] = 401
        chosen, _, audit = select(Inventory(p), requests)
        self.assertEqual(len(chosen), 4)
        self.assertEqual(audit["declined"]["cpu_millis"], 1)
        for fault in (dict(requests[0], binding_id="unknown"), dict(requests[0], tenant="t0"),
                      dict(requests[0], role="control"), dict(requests[0], time_bucket=False)):
            with self.assertRaises(ValueError):
                select(Inventory(p), [fault])
        with self.assertRaises(ValueError):
            select(Inventory(p), requests + [dict(requests[0], cause_family="conflict")])
        p["clusters"][0]["slots"] += 1
        with self.assertRaises(ValueError):
            Inventory(p)

    def test_cross_tenant_single_host_and_cross_site_job(self):
        p, requests = workload(clusters=2, hosts=12, tenants=1)
        for row in p["bindings"]:
            row["job_id"] = "shared"
        self.assertEqual(len(select(Inventory(p), requests)[0]), 2)
        p["bindings"].append(dict(p["bindings"][0], tenant="t2", binding_id="other"))
        requests = [requests[0], dict(requests[0], request_id="other", binding_id="other")]
        self.assertEqual(len(select(Inventory(p), requests)[0]), 1)

    def test_epoch_fencing_and_recovery(self):
        p, requests = workload()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            receipts = issue(p, requests, root, root / "first")
            self.assertEqual(len(receipts), 4)
            window = read(root / "allocation.json", trusted=True)
            for receipt in receipts:
                path = root / "first" / receipt["file"]
                self.assertEqual(read(path)["grant_id"], path.stem)
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(ValueError):
                issue(p, requests, root, root / "replay")
            p["allocation_epoch"] += 1
            with self.assertRaises(ValueError):
                issue(p, requests, root, root / "overlap")
            p["not_before_ns"] = window["next_ns"]
            p["not_after_ns"] = p["not_before_ns"] + 60 * SECOND
            p["bindings"][0]["rack"] = "different"
            with self.assertRaises(ValueError):
                issue(p, requests, root, root / "unversioned")
            p["topology_version"] += 1
            self.assertEqual(len(issue(p, requests, root, root / "second")), 4)
            window = read(root / "allocation.json", trusted=True)
            self.assertEqual(window["epoch"], 2)
            window["epoch"] -= 1
            window["next_ns"] = 1
            (root / "allocation.json").write_text(json.dumps(window))
            with self.assertRaises(ValueError):
                issue(p, requests, root, root / "damaged")

    def test_invalid_and_expired_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "input"
            path.write_text('{"x":1,"x":2}')
            with self.assertRaises(ValueError):
                read(path)
            path.write_text(json.dumps({"x": 1}))
            path.chmod(0o666)
            with self.assertRaises(ValueError):
                read(path, trusted=True)
            p, requests = workload()
            p.update(not_before_ns=SECOND, not_after_ns=61 * SECOND)
            with self.assertRaises(ValueError):
                issue(p, requests, root, root / "expired")
            self.assertFalse((root / "allocation.json").exists())

    def test_parallel_publishers_and_interrupted_distribution(self):
        p, requests = workload()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            def publish(number):
                try:
                    return len(issue(p, requests, root, root / str(number)))
                except (BlockingIOError, ValueError):
                    return 0

            with ThreadPoolExecutor(max_workers=4) as workers:
                self.assertEqual(sum(workers.map(publish, range(8))), 4)
            p["allocation_epoch"] += 1
            p["not_before_ns"] = read(root / "allocation.json")["next_ns"]
            p["not_after_ns"] = p["not_before_ns"] + 60 * SECOND
            write = grant_store.write

            def fail_distribution(path, data):
                if path.parent != root:
                    raise OSError("distribution interrupted")
                write(path, data)

            with patch.object(grant_store, "write", side_effect=fail_distribution):
                with self.assertRaises(OSError):
                    issue(p, requests, root, root / "interrupted")
            with self.assertRaises(ValueError):
                issue(p, requests, root, root / "retry")

    def test_allocation_cli_and_unchanged_standalone(self):
        p, requests = workload()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "policy.json").write_text(json.dumps(p))
            (root / "policy.json").chmod(0o600)
            (root / "requests.json").write_text(json.dumps(requests))
            (root / "state").mkdir(mode=0o700)
            command = [sys.executable, "-m", "scripts.presets"]
            allocation = [*command, "allocate", "--inventory", root / "policy.json", "--requests",
                          root / "requests.json", "--ledger", root / "state", "--out", root / "grants"]
            first = subprocess.run(allocation, capture_output=True, text=True, timeout=10)
            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(len(read(root / "grants" / "index.json")["permits"]), 4)
            allocation[-1] = root / "replay"
            replay = subprocess.run(allocation, capture_output=True, text=True, timeout=10)
            self.assertEqual(replay.returncode, 2)
            self.assertFalse((root / "replay").exists())
            rendered = subprocess.run([*command, "render", "local", "--tenant", "lab", "--job", "job",
                                       "--target", "node=300", "--out", root / "local"],
                                      capture_output=True, text=True, timeout=10)
            self.assertEqual(rendered.returncode, 0, rendered.stderr)
            local = root / "local" / "local-node.yaml"
            config = read(local)
            self.assertNotIn("static_grant", config)
            self.assertEqual(local.stat().st_mode & 0o777, 0o600)
            if "ETRACE_BINARY" in os.environ:
                validate = [os.environ["ETRACE_BINARY"], "agent", "--local", "--check-config", "--config", local]
                config["incident"] = {"enabled": True}
                config["causality"].update(adaptive=True, auto_followups=True, trigger_wait_ns=1000,
                                           allowed_probes=["sched_detail"])
                config["host_budget"] = dict(directory=str(root / "host"), capacity={k: 1 << 30 for k in RESOURCES})
                config["static_grant"] = dict(file=str(root / "absent.json"), authority="ops", site="s1",
                                              cluster_uid="c1", rack="unknown", domains=[], job_attempt="a",
                                              binding_id="binding", topology_version=5, binding_generation=34)
                local.write_text(json.dumps(config))
                parsed = subprocess.run(validate, capture_output=True, text=True, timeout=10)
                self.assertEqual(parsed.returncode, 0, parsed.stderr)
                del config["static_grant"]["binding_id"]
                local.write_text(json.dumps(config))
                invalid = subprocess.run(validate, capture_output=True, text=True, timeout=10)
                self.assertEqual(invalid.returncode, 2)

    def test_agent_digest(self):
        p = dict(topology_version=5, allocation_epoch=12, not_before_ns=90 * SECOND,
                 not_after_ns=125 * SECOND, max_ttl_seconds=20, clock_error_ns=10**6)
        row = dict(authority="ops", site="west", cluster_uid="c1", rack="rack1", host_id="node-a",
                   boot_id="boot-id", tenant="lab", job_id="train-42.1", job_attempt="a", binding_id="binding",
                   binding_generation=34, process_birth=82333, target_pid=200, domains=["power"],
                   resource_vector=dict(events_per_second=5000, export_bytes_per_second=1, rss_bytes=100,
                                        map_bytes=20, cpu_millis=250, bpf_cpu_millis=100,
                                        write_bytes_per_second=2 << 20))
        self.assertEqual(grant(p, row)["grant_id"], "2d43d8739d53988945ad5c581f4e275c0de444e2ad4d9ed279805ba99de4c481")


if __name__ == "__main__":
    unittest.main()
