# SPDX-License-Identifier: Apache-2.0
"""Pin one site wrapper to one authorized attempt, including its recovery action."""

import os
import time

from assurance import encoded, file_digest, number, parse, require, sha
from bounded import execute
from compare.common_schema import events


class Adapter:
    def __init__(self, binary, tool, request, lease):
        require(
            binary.is_absolute()
            and os.access(binary, os.X_OK)
            and file_digest(binary) == sha(tool["adapter_digest"]),
            "unapproved adapter",
        )
        require(
            lease["isolated"] is True
            and lease["automatic_expiry"] is True
            and lease["request"] == request
            and lease["expires_ns"] > time.time_ns() + (tool["timeout_s"] + 10) * 10**9,
            "unapproved or expired attempt",
        )
        self.path = str(binary)
        self.request = request
        self.tool = tool
        self.deadline = time.monotonic() + tool["timeout_s"]
        self.calls = []

    def call(self, operation):
        command = [self.path, operation]
        deadline = self.deadline + (10 if operation == "stop" else 0)
        code, raw = execute(
            command,
            encoded(self.request),
            deadline - time.monotonic(),
            4 << 20,
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
        )
        self.calls.append(dict(command=command, code=code))
        require(code == 0, "adapter returned error")
        row = parse(raw)
        require(
            row["attempt_id"] == self.request["attempt_id"]
            and row["trial_id"] == self.request["trial_id"]
            and row["tool_id"] == self.request["tool_id"]
            and row["operation"] == operation,
            "unbound adapter result",
        )
        return row

    def preflight(self):
        result = self.call("preflight")
        require(
            result["version"] == self.tool["version"]
            and result["image_digest"] == self.tool["image_digest"]
            and result["config_digest"] == self.request["config_digest"]
            and result["authorized"] is True
            and result["plugin_conflict"] is False
            and result["dependencies"] == self.tool["dependencies"],
            "preflight mismatch",
        )
        number(result["available_bytes"], "disk", self.tool["max_bytes"])
        return result

    def start(self):
        row = self.call("start")
        require(row["completed"] is True, "incomplete capture")
        return row

    def stop(self):
        row = self.call("stop")
        require(
            row["restored"] is True and row["before"] and row["before"] == row["after"], "incomplete recovery"
        )
        return row

    def collect(self):
        row = self.call("collect")
        sha(row["raw_digest"])
        number(row["raw_bytes"], "artifact size", 0, self.tool["max_bytes"])
        return row

    def normalize(self, row, bounds):
        observations = events(row["events"], bounds)
        require(
            number(row["normalized_count"], "normalized count") == len(observations)
            and row["origin"] == "tool"
            and isinstance(row["conversion_losses"], list),
            "unverified conversion",
        )
        return dict(
            events=observations,
            raw_digest=row["raw_digest"],
            bytes=row["raw_bytes"],
            conversion_losses=row["conversion_losses"],
        )
