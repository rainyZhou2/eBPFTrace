# SPDX-License-Identifier: Apache-2.0
"""Validate a frozen list and its ordered change stream without querying the live control plane."""

from typing import NamedTuple

from _records import number, require, token


class Lifetime(NamedTuple):
    start: int
    stop: int
    observed: int
    closed_at: int = 0

    def narrow(self, row):
        begin = number(row.get("valid_from_ns", self.start))
        end = number(row.get("valid_until_ns", self.stop), begin + 1)
        return Lifetime(max(begin, self.start), min(end, self.stop), number(row.get("observed_ns", self.observed)),
                        self.closed_at if end >= self.stop else 0)

    def intersection(self, other):
        return Lifetime(max(self.start, other.start), min(self.stop, other.stop),
                        max(self.observed, other.observed), max(self.closed_at, other.closed_at))


def pages(source, pods):
    if "pages" in source:
        require(not ({"pods"} if pods else {"nics", "paths"}) & source.keys(), "conflicting list sources")
        values = source["pages"]
    else:
        values = [source["pods"] if pods else source]
    require(isinstance(values, list) and 1 <= len(values) <= 256, "inventory page budget")
    cursor, revision, seen = "", None, set()
    for page in values:
        require(cursor is not None and page.get("cursor", "") == cursor, "non-contiguous inventory pages")
        if pods:
            current = token(page["metadata"]["resourceVersion"])
            cursor = page["metadata"].get("continue", "")
        else:
            current = token(page["revision"] if "pages" in source else source.get("revision", str(source["generation"])))
            require(current == source.get("revision", current), "foreign CMDB revision")
            cursor = page.get("next_cursor", "")
        require(revision in (None, current), "inventory revision changed")
        revision = current
        require(isinstance(cursor, str) and len(cursor) <= 4096 and cursor not in seen, "invalid inventory cursor")
        seen.add(cursor)
        yield page, revision
        if not cursor:
            cursor = None
    require(cursor is None, "truncated inventory pages")


def _key(kind, row):
    if kind == "pod":
        return kind, token(row["metadata"]["uid"])
    if kind == "rack":
        return kind, ""
    require(kind in ("nic", "path"), "unknown inventory kind")
    return kind, token(row["id"]), token(row["nic"]) if kind == "path" and "nic" in row else None


class Inventory:
    def __init__(self, batch, source, pods=False):
        self.history = []
        self.pages = 0
        self.revision = None
        active = {}
        initial = Lifetime(batch.start, batch.stop, batch.observed)
        if not pods:
            rack = source["rack"]
            active["rack", ""] = ({"id": rack} if isinstance(rack, str) else rack, initial, None)
        for page, revision in pages(source, pods):
            self.pages += 1
            self.revision = revision
            groups = [("pod", page["items"])] if pods else [("nic", page["nics"]), ("path", page["paths"])]
            for kind, items in groups:
                require(isinstance(items, list) and len(items) + len(active) <= 4097, "inventory size exceeded")
                for row in items:
                    key = _key(kind, row)
                    require(key not in active, "duplicate inventory item")
                    active[key] = row, initial, revision
        changes = source.get("changes", [])
        require(isinstance(changes, list) and len(changes) <= 4096, "inventory change budget")
        prior = batch.start
        revisions = {self.revision}
        for change in changes:
            kind = "pod" if pods else change["kind"]
            action = change["type"]
            require(action in ("ADDED", "MODIFIED", "DELETED") and change["previous_revision"] == self.revision,
                    "inventory change gap")
            row = change["object"]
            key = _key(kind, row)
            revision = token(row["metadata"]["resourceVersion"] if pods else change["revision"])
            require(revision not in revisions and (key in active) == (action != "ADDED"),
                    "duplicate or orphaned inventory change")
            at = number(change["effective_ns"], prior, batch.stop - 1)
            observed = number(change["observed_ns"], at, batch.observed)
            if key in active:
                old, previous, original = active.pop(key)
                require(at > previous.start, "ambiguous inventory change")
                self.history.append((kind, old, previous._replace(stop=at, closed_at=observed), original))
            if action != "DELETED":
                active[key] = row, Lifetime(at, batch.stop, observed), revision
            self.revision, prior = revision, at
            revisions.add(revision)
        self.history.extend((key[0], *entry) for key, entry in active.items())

    def entries(self, kind):
        for k, row, period, revision in self.history:
            if k == kind:
                window = period.narrow(row)
                if window.start < window.stop:
                    yield row, window, revision
