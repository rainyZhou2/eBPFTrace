# SPDX-License-Identifier: Apache-2.0
"""Reconstruct physical hit evidence from ordered target, page and BIO callbacks."""

from _records import digest, number, outcome, require, token

KINDS = {"TARGET", "DIRTY", "PAGE_WRITEBACK", "BIO_SUBMIT", "BIO_PAGES", "DEVICE_PAGES", "BIO_DISPATCH", "BIO_END", "FLUSH", "CONFIRM"}


def _int(value, low=1, high=(1 << 63) - 1):
    require(value.isascii() and value.isdecimal() and len(value) <= 20, "invalid device counter")
    return number(int(value), low, high)


def _range(offset, length):
    start = _int(offset, 0)
    return start, number(start + _int(length))


class Callbacks:
    """One sealed device stream for a single host boot. All callbacks use file byte coordinates."""

    def __init__(self, base, host, boot):
        self.host, self.boot = token(host), token(boot)
        self.targets = {token(t["id"]): t for t in base["targets"]}
        self.cluster, self.backend = base["cluster"], base["backend"]
        self.logical, self.bios, self.pages, self.owners = {}, {}, {}, {}
        self.count = self.projections = 0

    def accept(self, kind, args):
        self.count += 1
        require(self.count <= 65536 and kind in KINDS, "device callback budget")
        if kind == "TARGET":
            self._target(args)
        elif kind == "DEVICE_PAGES":
            device, generation, *values = args
            self._vectors(values, (token(device), _int(generation)))
        elif kind == "BIO_PAGES":
            self._vectors(args)
        elif kind == "BIO_SUBMIT":
            self._submit(args)
        elif kind in ("BIO_DISPATCH", "BIO_END"):
            self._progress(kind, args)
        else:
            name, *fields = args
            row = self.logical[token(name)]
            require("ack_ns" not in row and (kind == "CONFIRM" or not row.get("durable")), "retired target")
            if kind in ("DIRTY", "PAGE_WRITEBACK"):
                self._page(kind, name, row, fields)
            elif kind == "FLUSH":
                begin, end = fields
                require(row["buffered"] and row["bios"], "missing buffered write")
                start = _int(begin, max(self.bios[key]["complete_ns"] for key in row["bios"]))
                row.update(durable=True, flush_start_ns=start, flush_end_ns=_int(end, start))
            else:
                at, = fields
                require("ack_ns" not in row and row["bios"] and (not row["buffered"] or row.get("durable")),
                        "ack without completion")
                row.update(ack_ns=_int(at, max(row.get("flush_end_ns", 0),
                           max(self.bios[key]["complete_ns"] for key in row["bios"]))), ack_status="SATISFIED")

    def _target(self, args):
        (name, rid, attempt, target, device, generation, target_generation, fragment, role, offset, length,
         operation, buffered, retry, backoff, *binding) = args
        record = self.targets[token(target)]
        require((record["host"], record["host_boot"], record["device"], record["device_generation"],
                 record["target_generation"]) == (self.host, self.boot, token(device), _int(generation),
                                                  _int(target_generation)), "foreign target generation")
        require(token(name) not in self.logical and len(self.logical) < 16384 and operation in ("READ", "WRITE")
                and buffered in ("0", "1") and (buffered == "0" or operation == "WRITE"), "invalid target")
        start, end = _range(offset, length)
        member = dict(request_id=token(rid), attempt=_int(attempt), operation=operation, target=target, device=device,
                      device_generation=record["device_generation"], target_generation=record["target_generation"],
                      role=token(role), fragment=token(fragment), host_boot=self.boot, buffered=buffered == "1",
                      offset=start, length=end - start, bios=[], pages=[], actual_hit=True)
        if retry:
            member.update(retry_of=token(retry), backoff_ns=_int(backoff, 0))
        else:
            require(backoff == "0", "unbound backoff")
        if self.backend == "3fs":
            cluster, node, chunk, chain, version = binding
            require(cluster == self.cluster and node == record["nodeId"], "3FS target mismatch")
            member["threefs"] = dict(chunk_id=token(chunk), chain_id=token(chain), chain_version=token(version),
                                     operation=operation, offset=start, length=end - start)
        else:
            require(self.backend == "object" and not binding, "unexpected target evidence")
        self.logical[name] = member

    def _page(self, kind, name, row, args):
        page, epoch, *fields = args
        key = token(page), _int(epoch)
        require(row["buffered"], "invalid page callback")
        if kind == "DIRTY":
            offset, length, dirty = fields
            start, end = _range(offset, length)
            require(key not in self.pages and len(row["pages"]) < 64 and row["offset"] <= start
                    and end <= row["offset"] + row["length"], "unbound dirty page")
            self.pages[key] = dict(id=page, generation=key[1], offset=start, length=end - start, dirty_ns=_int(dirty))
            self.owners[key] = name
            row["pages"].append(key)
        else:
            writeback, at = fields
            data = self.pages[key]
            require(key in row["pages"] and "writeback_ns" not in data, "writeback generation mismatch")
            data.update(writeback_id=token(writeback), writeback_ns=_int(at, data["dirty_ns"]))

    def _vectors(self, args, device=None):
        _, _, offset, length, at, *refs = args
        require(2 <= len(refs) <= 128 and len(refs) % 2 == 0, "invalid BIO vectors")
        cursor, end = _range(offset, length)
        members = []
        for i in range(0, len(refs), 2):
            key = token(refs[i]), _int(refs[i + 1])
            require(key in self.pages, "unknown BIO page")
            page = self.pages[key]
            require(0 < page.get("writeback_ns", 0) <= _int(at) and
                    (page["offset"] == cursor or (i == 0 and page["offset"] < cursor)) and
                    cursor < min(end, page["offset"] + page["length"]), "missing or stale BIO page")
            cursor = min(end, page["offset"] + page["length"])
            owner = self.owners[key]
            if device:
                target = self.logical[owner]
                require((target["device"], target["device_generation"]) == device, "BIO device mismatch")
            if not members or members[-1] != owner:
                members.append(owner)
        require(cursor == end, "incomplete BIO vectors")
        self._submit(args[:5] + members)

    def _submit(self, args):
        bio, generation, offset, length, at, *members = args
        key = token(bio), _int(generation)
        self.projections += len(members)
        require(self.projections <= 16384, "projection budget")
        require(1 <= len(members) <= 64 and len(set(members)) == len(members) and key not in self.bios
                and len(self.bios) < 16384, "ambiguous BIO")
        start, end = _range(offset, length)
        cursor = start
        primary = self.logical[members[0]]
        slices = []
        for name in members:
            row = self.logical[name]
            require("ack_ns" not in row and not row.get("durable") and len(row["bios"]) < 64
                    and all(row[k] == primary[k] for k in ("target", "operation", "buffered")),
                    "invalid BIO membership")
            left = max(start, row["offset"])
            right = min(end, row["offset"] + row["length"])
            require(cursor == left and left < right, "BIO range gap")
            slices.append((name, left, right))
            cursor = right
            if row["buffered"]:
                require(row["pages"] and all("writeback_ns" in self.pages[p] for p in row["pages"]
                                              if self.pages[p]["offset"] < right and
                                              self.pages[p]["offset"] + self.pages[p]["length"] > left),
                        "missing writeback before submission")
            for prior in row["bios"]:
                previous = self.bios[prior]
                if previous["bio_offset"] < right and previous["bio_offset"] + previous["bio_length"] > left:
                    require(previous.get("status") == "SATISFIED" and previous["complete_ns"] <= _int(at)
                            and previous["bio_offset"] + previous["bio_completed"] <= left,
                            "unverified short write retry")
            row["bios"].append(key)
        require(cursor == end, "incomplete BIO")
        self.bios[key] = dict(issue_ns=_int(at), bio_generation=key[1], slices=slices, bio_offset=start,
                              physical_id=digest("bio", self.boot, primary["device"], key), bio_length=end - start)

    def _progress(self, kind, args):
        bio, generation, at, *fields = args
        record = self.bios[token(bio), _int(generation)]
        require("complete_ns" not in record, "duplicate BIO completion")
        if kind == "BIO_DISPATCH":
            require(not fields and "service_ns" not in record, "duplicate dispatch")
            record["service_ns"] = _int(at, record["issue_ns"])
        else:
            status, written = fields
            count = _int(written, 0, record["bio_length"])
            require((status == "SATISFIED") == (count > 0), "ambiguous short completion")
            record.update(complete_ns=_int(at, record.get("service_ns", record["issue_ns"])),
                          status=outcome(status), bio_completed=count)

    def hits(self):
        require(self.logical and self.bios and all("complete_ns" in b for b in self.bios.values()),
                "missing terminal BIO")
        projected = {key: [] for key in self.logical}
        page_refs = 0
        for bio in self.bios.values():
            stop = bio["bio_offset"] + (bio["bio_completed"] or bio["bio_length"])
            for name, left, right in bio["slices"]:
                if left >= stop:
                    continue
                row = self.logical[name]
                require(len(projected[name]) < 64, "split budget")
                service = {k: v for k, v in row.items() if k not in (
                    "bios", "pages", "ack_ns", "ack_status", "durable", "flush_start_ns", "flush_end_ns")}
                service.update({k: v for k, v in bio.items() if k != "slices"})
                service.update(offset=left, length=min(right, stop) - left)
                if row["buffered"]:
                    pages = [self.pages[p] for p in row["pages"] if self.pages[p]["offset"] < min(right, stop)
                             and self.pages[p]["offset"] + self.pages[p]["length"] > left]
                    page_refs += len(pages)
                    require(page_refs <= 65536, "page projection budget")
                    require(pages and len({p["writeback_id"] for p in pages}) == 1,
                            "missing or ambiguous writeback")
                    service.update(writeback_id=pages[0]["writeback_id"], dirty_ns=min(p["dirty_ns"] for p in pages),
                                   writeback_ns=max(p["writeback_ns"] for p in pages), page_lineage=pages)
                projected[name].append(service)
        for name, rows in projected.items():
            source = self.logical[name]
            require(rows, "no observed bytes for target")
            rows.sort(key=lambda s: (s["complete_ns"], s["physical_id"]))
            for row in rows[:-1]:
                row["io_id"] = digest("segment", name, row["physical_id"])
            last = rows[-1]
            last["io_id"] = name
            if "ack_ns" in source:
                require(all(s["status"] == "SATISFIED" for s in rows), "failed delivery")
                last.update(ack_status="SATISFIED", ack_ns=source["ack_ns"], segments=[s["io_id"] for s in rows])
            for field in ("durable", "flush_start_ns", "flush_end_ns"):
                if field in source:
                    last[field] = source[field]
            yield from rows


def verify_physical(services, requests, request_key, same_content):
    groups = {}
    for service in services:
        if not ({"bio_offset", "bio_length", "bio_completed", "bio_generation", "page_lineage"} & service.keys()):
            continue
        physical = token(service["physical_id"])
        group = groups.setdefault(physical, [])
        require(len(group) < 64 and "merged" not in service and "completed_length" not in service,
                "ambiguous physical projection")
        group.append(service)
        if service["buffered"]:
            pages = service["page_lineage"]
            require(0 < len(pages) <= 64 and min(p["dirty_ns"] for p in pages) == service["dirty_ns"]
                    and max(p["writeback_ns"] for p in pages) == service["writeback_ns"], "missing dirty evidence")
            start = cursor = number(service["offset"], 0)
            end = start + number(service["length"])
            request = requests[request_key(service)]
            for p in sorted(pages, key=lambda item: item["offset"]):
                pos = number(p["offset"], request["offset"])
                stop = number(pos + number(p["length"]), pos + 1, request["offset"] + request["length"])
                require(token(p["id"]) and number(p["generation"]) and p["writeback_id"] == service["writeback_id"]
                        and request["issue_ns"] <= number(p["dirty_ns"]) <= number(p["writeback_ns"]) <= service["issue_ns"]
                        and max(pos, start) == cursor < min(stop, end), "unverified dirty-to-BIO mapping")
                cursor = min(stop, end)
            require(cursor == end, "writeback gap")
        else:
            require("page_lineage" not in service, "unexpected page mapping")
    for group in groups.values():
        first = group[0]
        cursor = number(first["bio_offset"], 0)
        length = number(first["bio_length"])
        completed = number(first["bio_completed"], 0, length)
        require((completed > 0) == (first["status"] == "SATISFIED") and number(first["bio_generation"]),
                "invalid BIO completion")
        stop = number(cursor + (completed or length))
        request = requests[request_key(first)]
        require(completed in (0, length) or request["operation"] == "WRITE", "short read")
        for row in sorted(group, key=lambda r: r["offset"]):
            require(row["offset"] == cursor and same_content(request, requests[request_key(row)])
                    and all(row.get(k) == first.get(k) for k in (
                        "target", "device", "device_generation", "host_boot", "bio_generation", "bio_offset",
                        "bio_length", "bio_completed", "buffered", "issue_ns", "service_ns", "complete_ns", "status")),
                    "conflicting BIO projections")
            cursor += number(row["length"])
        require(cursor == stop, "unobserved BIO bytes")
