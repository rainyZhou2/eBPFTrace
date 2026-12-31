# SPDX-License-Identifier: Apache-2.0
"""Cross-verify membership, archive provenance, frozen bindings and clock coverage."""

from collections import Counter
import hashlib
import struct

from assurance import digest, encoded, identity, number, require, token


def _read_varint(buf, offset):
    shift = 0
    result = 0
    while True:
        require(offset < len(buf) and shift <= 63, "truncated protobuf varint")
        byte = buf[offset]
        offset += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, offset
        shift += 7


def _decode_proto_fields(buf):
    offset = 0
    fields = []
    while offset < len(buf):
        tag, offset = _read_varint(buf, offset)
        field_no, wire_type = tag >> 3, tag & 0x07
        require(field_no > 0, "invalid protobuf tag")
        if wire_type == 0:
            val, offset = _read_varint(buf, offset)
            fields.append((field_no, wire_type, val))
        elif wire_type == 1:
            require(offset + 8 <= len(buf), "truncated fixed64")
            fields.append((field_no, wire_type, buf[offset : offset + 8]))
            offset += 8
        elif wire_type == 2:
            length, offset = _read_varint(buf, offset)
            require(offset + length <= len(buf), "truncated length-delimited field")
            fields.append((field_no, wire_type, buf[offset : offset + length]))
            offset += length
        elif wire_type == 5:
            require(offset + 4 <= len(buf), "truncated fixed32")
            fields.append((field_no, wire_type, buf[offset : offset + 4]))
            offset += 4
        else:
            raise ValueError("unsupported protobuf wire type")
    return fields


def inspect_archive_bytes(raw):
    require(isinstance(raw, (bytes, bytearray)) and len(raw) >= 32 + 64 + 96, "archive too small")
    require(raw[:8] == b"ETRACE01" and raw[-96:-88] == b"ETEND001", "invalid archive magic")
    major, minor, hdr_flags, reserved = struct.unpack("<HHI16s", raw[8:32])
    require(major == 1 and hdr_flags == 0 and reserved == b"\x00" * 16, "unsupported archive header")
    dir_offset, dir_size, total_bytes, dir_sha, prefix_sha = struct.unpack("<QQQ32s32s", raw[-88:])
    require(total_bytes == len(raw), "archive length mismatch")
    prefix = raw[:-96]
    require(hashlib.sha256(prefix).digest() == prefix_sha, "archive prefix digest mismatch")
    require(32 <= dir_offset and dir_offset + dir_size == len(prefix) and dir_size >= 64, "invalid directory bounds")
    dir_frame = prefix[dir_offset : dir_offset + dir_size]
    require(hashlib.sha256(dir_frame).digest() == dir_sha, "archive directory digest mismatch")

    offset = 32
    expected_ordinal = 1
    metadata = None
    while offset < dir_offset:
        require(offset + 64 <= dir_offset, "truncated archive frame header")
        kind, flags, hdr_size, ordinal, stored_len, raw_len, body_sha = struct.unpack(
            "<HHIQQQ32s", prefix[offset : offset + 64]
        )
        require(
            hdr_size == 64
            and (flags & ~1) == 0
            and ordinal == expected_ordinal
            and stored_len == raw_len
            and offset + 64 + stored_len <= dir_offset,
            "invalid archive frame header",
        )
        body = prefix[offset + 64 : offset + 64 + stored_len]
        require(hashlib.sha256(body).digest() == body_sha, "archive frame payload digest mismatch")
        if kind == 1:
            require(metadata is None, "duplicate CaptureMetadata frame")
            str_map = {
                1: "archive_uuid",
                2: "tenant",
                3: "job_id",
                4: "run_id",
                5: "session_id",
                6: "host_id",
                7: "boot_id",
                8: "process_generation",
                18: "inventory_digest",
            }
            parsed = {name: "" for name in str_map.values()}
            parsed["profile_only"] = False
            for fno, wtype, val in _decode_proto_fields(body):
                if fno in str_map and wtype == 2:
                    parsed[str_map[fno]] = val.decode("utf-8")
                elif fno == 16 and wtype == 0:
                    parsed["profile_only"] = bool(val)
            metadata = parsed
        offset += 64 + stored_len
        expected_ordinal += 1

    dir_kind, dir_flags, dir_hdr_size, dir_ord, dir_stored, dir_raw, dir_body_sha = struct.unpack(
        "<HHIQQQ32s", dir_frame[:64]
    )
    require(
        dir_kind == 255
        and dir_hdr_size == 64
        and (dir_flags & ~1) == 0
        and dir_ord == expected_ordinal
        and dir_stored == dir_raw == dir_size - 64,
        "invalid directory frame header",
    )
    dir_body = dir_frame[64:]
    require(hashlib.sha256(dir_body).digest() == dir_body_sha, "directory body digest mismatch")
    require(metadata is not None, "missing CaptureMetadata frame")
    return dict(
        archive_id=prefix_sha.hex(),
        minor=minor,
        frames=expected_ordinal - 1,
        metadata=metadata,
    )


def verify_bound_slots(slots, bindings, declared, clocks, extra=()):
    slots, bindings, declared, clocks, extra = map(list, (slots, bindings, declared, clocks, extra))
    if not slots or len(slots) != len(set(slots)):
        return "INVALID"
    for seq in (bindings, declared, clocks, extra):
        if any(n > 1 for n in Counter(seq).values()):
            return "INVALID"
    covered = {slot for slot, _ in bindings}
    if covered - set(slots):
        return "INVALID"
    required = {key for _, key in bindings}
    if set(extra) & required:
        return "INVALID"
    if (set(declared) | set(clocks)) - required - set(extra):
        return "INVALID"
    if covered != set(slots) or required - set(declared) or required - set(clocks):
        return "MISSING"
    if set(declared) != set(clocks):
        return "MISSING"
    return "BOUND"


def verify_evidence_set(authority, inventory, bindings, observed, archive_views, cut, clocks, policy=None):
    policy = policy or {}
    conflicts = []
    missing = []

    if inventory.get("authority") != authority:
        return dict(grade="INVALID", missing=[], conflicts=["authority_mismatch"], covered_intervals=[])

    run_key = identity(inventory, "run_id", "attempt_id")
    if identity(cut, "run_id", "attempt_id") != run_key:
        return dict(grade="INVALID", missing=[], conflicts=["cut_attempt_mismatch"], covered_intervals=[])

    ranks_spec = list(inventory.get("ranks", ()))
    if not ranks_spec or len(ranks_spec) > 1024:
        return dict(grade="INVALID", missing=[], conflicts=["invalid_rank_inventory"], covered_intervals=[])

    expected_ranks = {}
    expected_nodes = {}
    for row in ranks_spec:
        r = number(row["rank"], "rank", 0, 1023)
        if r in expected_ranks:
            return dict(grade="INVALID", missing=[], conflicts=["duplicate_inventory_rank"], covered_intervals=[])
        expected_ranks[r] = row
        node_uid = row["node_uid"]
        boot_id = row["boot_id"]
        if expected_nodes.setdefault(node_uid, boot_id) != boot_id:
            return dict(grade="INVALID", missing=[], conflicts=["inconsistent_node_boot"], covered_intervals=[])

    seen_archive_ids = set()
    seen_archive_uuids = set()
    if archive_views is not None:
        for node_uid, boot_id in sorted(expected_nodes.items()):
            if node_uid not in archive_views:
                missing.append(f"archive:{node_uid}")
                continue
            view = archive_views[node_uid]
            aid = view["archive_id"]
            meta = view["metadata"]
            auuid = meta.get("archive_uuid", "")
            if aid in seen_archive_ids or (auuid and auuid in seen_archive_uuids):
                conflicts.append(f"duplicate_archive:{node_uid}")
                continue
            seen_archive_ids.add(aid)
            if auuid:
                seen_archive_uuids.add(auuid)
            if (
                meta.get("tenant") != inventory["tenant"]
                or meta.get("job_id") != inventory["job_id"]
                or meta.get("run_id") != inventory["run_id"]
                or meta.get("host_id") != node_uid
                or meta.get("boot_id") != boot_id
            ):
                conflicts.append(f"foreign_archive_metadata:{node_uid}")

    observed_list = list(observed)
    observed_by_rank = {}
    for item in observed_list:
        if identity(item, "run_id", "attempt_id") != run_key:
            conflicts.append("foreign_observed_attempt")
            continue
        r = number(item["rank"], "rank", 0, 1023)
        if r not in expected_ranks or r in observed_by_rank:
            conflicts.append(f"invalid_observed_rank:{r}")
            continue
        observed_by_rank[r] = item

    for r in sorted(expected_ranks):
        if r not in observed_by_rank:
            missing.append(f"rank:{r}")

    declared_sources = list(cut.get("sources", ()))
    if not declared_sources or len(declared_sources) > 8192:
        return dict(grade="INVALID", missing=[], conflicts=["invalid_cut_sources"], covered_intervals=[])
    declared_keys = [identity(row, "source", "epoch") for row in declared_sources]

    clock_rows = list(clocks)
    if len(clock_rows) > 8192:
        return dict(grade="INVALID", missing=[], conflicts=["too_many_clocks"], covered_intervals=[])
    received_keys = []
    for row in clock_rows:
        if identity(row, "run_id", "attempt_id") != run_key:
            conflicts.append("foreign_clock_attempt")
        received_keys.append(identity(row, "source", "epoch"))

    slot_ids = sorted(expected_ranks)
    slot_bindings = []
    if bindings is not None:
        seen_binding_ranks = set()
        for row in bindings:
            if "run_id" in row and identity(row, "run_id", "attempt_id") != run_key:
                conflicts.append("foreign_binding_attempt")
                continue
            r = number(row["rank"], "rank", 0, 1023)
            if r not in expected_ranks or r in seen_binding_ranks:
                conflicts.append(f"invalid_binding_rank:{r}")
                continue
            seen_binding_ranks.add(r)
            src_inst = token(row["source_instance"], "source_instance")
            if r in observed_by_rank and observed_by_rank[r]["workload"]["source_instance"] != src_inst:
                conflicts.append(f"binding_source_mismatch:{r}")
            ckey = (token(row["clock_source"], "clock_source"), token(row["clock_epoch"], "clock_epoch"))
            slot_bindings.append((r, ckey))
    else:
        default_epochs = {ep for _, ep in declared_keys}
        inferred_epoch = next(iter(default_epochs)) if len(default_epochs) == 1 else "epoch"
        for r in slot_ids:
            if r in observed_by_rank:
                src_inst = token(observed_by_rank[r]["workload"]["source_instance"], "source_instance")
                slot_bindings.append((r, (src_inst, inferred_epoch)))

    aux_clocks = [tuple(item) for item in policy.get("auxiliary_clocks", ())]
    slot_verdict = verify_bound_slots(slot_ids, slot_bindings, declared_keys, received_keys, aux_clocks)
    if slot_verdict == "INVALID":
        conflicts.append("invalid_slot_to_clock_binding")
    elif slot_verdict == "MISSING":
        bound_ranks = {r for r, _ in slot_bindings}
        for r in slot_ids:
            if r not in bound_ranks:
                missing.append(f"binding_rank:{r}")
        req_clocks = {ck for _, ck in slot_bindings}
        for src, ep in sorted(req_clocks - set(declared_keys)):
            missing.append(f"cut_clock:{src}@{ep}")
        for src, ep in sorted(req_clocks - set(received_keys)):
            missing.append(f"received_clock:{src}@{ep}")

    if conflicts:
        return dict(
            grade="INVALID",
            missing=sorted(set(missing)),
            conflicts=sorted(set(conflicts)),
            covered_intervals=[],
            checked_sources=[],
            authority_digest=digest(encoded(inventory)),
            membership_digest=digest(encoded(observed_list)),
            revision=1,
        )

    req_begin = number(cut["begin_ns"], "begin")
    req_end = number(cut["end_ns"], "end", req_begin + 1)
    inter_begin, inter_end = req_begin, req_end
    required_clock_set = {ck for _, ck in slot_bindings}
    if policy.get("intersect_auxiliary", False):
        required_clock_set |= set(aux_clocks)

    all_gaps = []
    clock_by_key = {identity(row, "source", "epoch"): row for row in clock_rows}
    for ckey in sorted(required_clock_set):
        if ckey not in clock_by_key:
            missing.append(f"clock:{ckey[0]}@{ckey[1]}")
            continue
        row = clock_by_key[ckey]
        age = number(row["sample_age_ns"], "sample age")
        if (
            age > 30000000000
            or row["synced"] is not True
            or row["watermark_closed"] is not True
            or row["continuous"] is not True
            or row["clock_domain"] != cut["clock_domain"]
        ):
            missing.append(f"degraded_clock:{ckey[0]}@{ckey[1]}")
            continue
        number(row["durable_seq"], "durable sequence", number(row["last_seq"], "last sequence", 1))
        number(row["received_ns"], "receipt", 1, cut["cutoff_ns"])
        lower = number(row["start_latest_ns"], "start")
        upper = number(row["end_earliest_ns"], "end")
        inter_begin = max(inter_begin, lower)
        inter_end = min(inter_end, upper)
        for left, right in row["gaps"]:
            require(len(all_gaps) < 65536, "too many gaps")
            all_gaps.append((number(left, "gap start"), number(right, "gap end", left + 1)))

    merged_gaps = []
    for left, right in sorted(all_gaps):
        if merged_gaps and left <= merged_gaps[-1][1]:
            merged_gaps[-1] = (merged_gaps[-1][0], max(merged_gaps[-1][1], right))
        else:
            merged_gaps.append((left, right))

    cursor = inter_begin
    windows = []
    for left, right in merged_gaps:
        if cursor < min(left, inter_end):
            windows.append([cursor, min(left, inter_end)])
        cursor = max(cursor, right)
    if cursor < inter_end:
        windows.append([cursor, inter_end])

    covers_requested = windows == [[req_begin, req_end]]
    if not covers_requested:
        missing.append("common_window_incomplete")

    grade = "COLLECTED" if not missing else "MISSING"
    return dict(
        grade=grade,
        missing=sorted(set(missing)),
        conflicts=[],
        covered_intervals=[] if missing else windows,
        checked_sources=[f"{s}@{e}" for s, e in sorted(required_clock_set)],
        authority_digest=digest(encoded(inventory)),
        membership_digest=digest(encoded(observed_list)),
        revision=1,
    )
