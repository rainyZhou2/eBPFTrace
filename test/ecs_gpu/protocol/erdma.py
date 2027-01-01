# SPDX-License-Identifier: Apache-2.0
"""Bind Ring connector zero to physical eRDMA ports and the measured host interval."""
from collections import Counter
import re

from control import ERDMA_PORTS
from evidence import require
from fabric import nccl_routes


class RingNetwork:
    def __init__(self):
        self.probes = []
        self.nodes = {}
        self.qps = set()
        self.ports = {"send": {}, "receive": {}}
        self.ring = {"send": {}, "receive": {}}

    def add_rank(self, files, rows):
        first = rows[0]
        width = first["nranks"] // 2
        rank = first["rank"]
        expected = set(ERDMA_PORTS)
        host, _, bus, paths, qps, slots = nccl_routes.rank_log(
            files["nccl.log"], first["pid"], rank, width, expected, single_visible_gpu=True
        )
        require(host == first["host"], "wrong eRDMA host")
        if rank % width == 0:
            self.probes.extend(nccl_routes.archive_pairs(files, host, expected))
        identity = nccl_routes.parse(files["identity.json"])
        boot = nccl_routes.token(identity["boot"])
        require(identity["host"] == host and identity["pid"] == first["pid"] and identity["rank"] == rank,
                "process and probe ownership mismatch")
        node = self.nodes.setdefault(host, dict(boot=boot, pci=slots, buses=set(), begin=1 << 64, end=0))
        require(node["boot"] == boot and node["pci"] == slots and bus not in node["buses"],
                "mixed boot, duplicate GPU bus or inconsistent eRDMA inventory")
        node["buses"].add(bus)
        node["begin"] = min(node["begin"], first["start_ns"])
        node["end"] = max(node["end"], max(row["arrival_ns"] + row["host_elapsed_ns"] for row in rows))
        for port, number in qps:
            require((host, port, number) not in self.qps, "reused eRDMA QP")
            self.qps.add((host, port, number))
        for key, (side, port) in paths.items():
            require(key not in self.ports[side], "reused eRDMA connector")
            self.ports[side][key] = host, port

    def bind(self, key, side, mode):
        channel, sender, receiver = key
        route = channel, 0, sender, receiver
        require(re.fullmatch(r"NET/IB/[0-9]+(?:/GDRDMA)?", mode) and route in self.ports[side]
                and key not in self.ring[side], "unverified eRDMA ring connector")
        host, port = self.ports[side][route]
        self.ring[side][key] = dict(host=host, port=port, mode=mode)

    def verify(self, job):
        require(self.ports["send"].keys() == self.ports["receive"].keys()
                and self.ring["send"] and self.ring["send"].keys() == self.ring["receive"].keys(),
                "unpaired eRDMA connector")
        observed = nccl_routes.snapshots(job, set(ERDMA_PORTS), self.probes)
        devices = []
        for host, node in sorted(self.nodes.items()):
            for port in ERDMA_PORTS:
                pair = observed[port].get(host)
                require(pair and pair[0]["boot"] == node["boot"], "eRDMA probe or boot mismatch")
                activity = nccl_routes.counters(pair, node["begin"], node["end"], node["pci"][port])
                roles = Counter(side for side, paths in self.ring.items() for path in paths.values()
                                if (path["host"], path["port"]) == (host, port))
                require(roles["send"] and roles["receive"], "missing bidirectional Ring route on requested HCA")
                devices.append(dict(host=host, boot=node["boot"], port=port, pci=node["pci"][port], send=roles["send"],
                                    receive=roles["receive"], **activity))
        links = [dict(channel=key[0], sender=key[1], receiver=key[2], send=self.ring["send"][key],
                      receive=self.ring["receive"][key]) for key in sorted(self.ring["send"])]
        return dict(status="RING_IB_ROUTES_VERIFIED", links=links, ports=devices, gpudirect_verified=False,
                    send_qps=len(self.qps), hardware_accepted=False)


def placement(network):
    return [(port["host"], port["boot"], port["port"], port["pci"]) for port in network["ports"]]
