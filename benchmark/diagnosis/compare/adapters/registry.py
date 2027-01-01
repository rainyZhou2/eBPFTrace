# SPDX-License-Identifier: Apache-2.0
"""Registry and dispatcher for external competitor normalization adapters."""

from assurance import require
from compare.adapters import (
    dpro,
    hta,
    nsys,
    offwaketime,
    perfetto,
    torch_flight_recorder,
)

ADAPTERS = {
    offwaketime.TOOL_ID: offwaketime,
    perfetto.TOOL_ID: perfetto,
    nsys.TOOL_ID: nsys,
    torch_flight_recorder.TOOL_ID: torch_flight_recorder,
    hta.TOOL_ID: hta,
    dpro.TOOL_ID: dpro,
}


def get_normalizer(tool_id):
    require(tool_id in ADAPTERS, f"unregistered competitor adapter: {tool_id}")
    return ADAPTERS[tool_id]


def normalize_tool_output(tool_id, payload, bounds, *, tool_entry=None):
    adapter = get_normalizer(tool_id)
    if tool_id == "dpro":
        return adapter.normalize(payload, bounds, tool_entry=tool_entry)
    return adapter.normalize(payload, bounds)
