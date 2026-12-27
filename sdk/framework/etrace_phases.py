"""Phase values from causality/v1/events.proto, checked by the SDK contract tests."""

PHASES = {
    1: "HOST_ARRIVAL",
    2: "ENQUEUED",
    3: "DEVICE_READY",
    4: "TRANSFER",
    5: "DEVICE_COMPLETE",
}


def phase_name(value):
    if type(value) is int and value in PHASES:
        return PHASES[value]
    if isinstance(value, str) and value in PHASES.values():
        return value
    raise ValueError("unknown collective phase")
