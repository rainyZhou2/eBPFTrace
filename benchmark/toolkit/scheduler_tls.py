# SPDX-License-Identifier: Apache-2.0
"""Allocation-scoped TLS endpoints supplied independently by the trusted scheduler."""

from contextlib import contextmanager
import ipaddress
import os
from pathlib import Path
import socket
import ssl
import stat
import time

from allocation import private, read_json
from assurance import digest, number, require, sha


def timeout(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("scheduler deadline")
    return remaining


def credential(path):
    path = Path(path)
    private(path.parent)
    info = path.lstat()
    require(
        stat.S_ISREG(info.st_mode)
        and 0 < info.st_size <= 1 << 20
        and info.st_uid == os.geteuid()
        and info.st_nlink == 1
        and not info.st_mode & 0o077,
        "invalid TLS material",
    )
    return path


class Endpoints:
    def __init__(self, path, plan_digest, slots, *, server):
        config = read_json(credential(path), 1 << 20)
        require(
            isinstance(config, dict)
            and set(config) == {"schema", "plan_digest", "ca", "certificate", "key", "peers"}
            and config["schema"] == "etrace.scheduler-tls/v1"
            and config["plan_digest"] == plan_digest
            and isinstance(config["peers"], dict)
            and config["peers"].keys() == set(slots),
            "TLS allocation mismatch",
        )
        self.peers = {}
        for slot, peer in config["peers"].items():
            require(
                isinstance(peer, dict)
                and set(peer) == {"ip", "port", "peer_sha256"}
                and isinstance(peer["ip"], str)
                and "%" not in peer["ip"],
                "invalid peer",
            )
            ip = ipaddress.ip_address(peer["ip"])
            require(not ip.is_unspecified and not ip.is_multicast, "invalid endpoint")
            port = number(peer["port"], "port", 1, 65535)
            self.peers[slot] = (
                socket.AF_INET if ip.version == 4 else socket.AF_INET6,
                (str(ip), port),
                sha(peer["peer_sha256"]),
            )
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
        self.context.minimum_version = ssl.TLSVersion.TLSv1_3
        self.context.verify_mode = ssl.CERT_REQUIRED
        self.context.load_verify_locations(cafile=credential(config["ca"]))
        self.context.load_cert_chain(
            credential(config["certificate"]), credential(config["key"]), password=lambda: b""
        )

    @contextmanager
    def listen(self, slot):
        family, address, _ = self.peers[slot]
        with socket.socket(family, socket.SOCK_STREAM) as listener:
            listener.bind(address)
            listener.listen(4)
            yield listener

    @contextmanager
    def connect(self, slot, deadline):
        family, address, _ = self.peers[slot]
        with socket.socket(family, socket.SOCK_STREAM) as sock:
            sock.settimeout(timeout(deadline))
            sock.connect(address)
            with self.authenticate(sock, slot, deadline, server=False) as client:
                yield client

    def authenticate(self, sock, slot, deadline, *, server):
        _, address, pin = self.peers[slot]
        sock.settimeout(timeout(deadline))
        channel = self.context.wrap_socket(
            sock, server_side=server, server_hostname=None if server else address[0]
        )
        if digest(channel.getpeercert(binary_form=True)) != pin:
            channel.close()
            raise ssl.SSLError("unexpected scheduler certificate")
        return channel
