# eTrace archive v1

An archive is one seekable file. It contains uncompressed protobuf payloads. See
[archive.proto](archive.proto) for all field numbers and wire types and the
[synthetic archive](../../../../../test/toolkit/golden/wait.etrace) for a portable test input.
Treat every field, including the claimed origin of a record, as unverified input.
The SHA-256 checks detect changes. They provide no authentication or encryption.

## Binary layout

All integer fields are unsigned little-endian. There is no padding. Offsets start
at zero. Digests in the binary headers and `FrameEntry.sha256` are raw 32-byte
values. Archive IDs and references in string fields are 64 lowercase hex digits.

| Structure | Byte offsets and field sizes |
| --- | --- |
| Header, 32 bytes | 0 `ETRACE01` (8), 8 major (2), 10 minor (2), 12 flags (4), 16 reserved (16) |
| Frame header, 64 bytes | 0 kind (2), 2 flags (2), 4 header size (4), 8 ordinal (8), 16 stored length (8), 24 raw length (8), 32 payload SHA-256 (32) |
| Frame body | Stored length bytes immediately following the header |
| Directory | One final frame of kind 255 containing an `ArchiveIndex` |
| Footer, 96 bytes | 0 `ETEND001` (8), 8 directory offset (8), 16 directory size (8), 24 total bytes (8), 32 directory SHA-256 (32), 64 prefix SHA-256 (32) |

Writers emit version 1.0 with zero header flags and reserved bytes. The reader
permits an additive minor version with compatible flags. Bit zero in each frame
flags field means required. All other bits must be zero. The two length fields
must agree. The ordinal starts at 1. The directory lists all preceding frames
exactly once in physical order. Entries cannot overlap, leave gaps, or refer
outside the payload area. The directory size and digest include its 64-byte
header. The prefix ends immediately before the footer. The archive ID is the
hex encoding of the prefix digest. The independent `archive_uuid` is a 128-bit
identifier encoded in 32 lowercase hex digits.

Readers verify the directory and all frames before exposing the archive. A
subsequent read rechecks the requested header and body on the original descriptor.
The C++ descriptor constructor duplicates a read-only regular file and uses
`pread`. The caller retains ownership of the original descriptor. A borrowed
buffer must remain immutable for the lifetime of its reader.

## Payload dictionary

| Kind | Payload | Interpretation |
| --- | --- | --- |
| 1 | `CaptureMetadata` | Required exactly once. Binds tenant, job attempt, run, session, host, boot, target generation, policy, source set, gaps, parent digests and window IDs |
| 2 | `etrace.v1.Batch` | Original profile batch including any original batch ID and event offset |
| 3 | `etrace.causality.v1.FactBatch` | Original facts and any trigger |
| 4 | `ClockEvidence` | Clock domain mapping, epoch, synchronization state and error bound |
| 5 | `CoverageLedger` | Observed per-stream sequence bounds and cutoff, gaps and delivery counters |
| 6 | `etrace.causality.v1.WindowInput` | Exact replay requires a solver policy and a manifest |
| 7 | `etrace.causality.v1.ImpactReplay` | A sealed window and its resource filter |
| 8 | `PlanJournal` | Plan identity, event kind, correction and serialized outcome |
| 9 | `SymbolTable` | Build IDs, offsets and resolved names |
| 10 | `etrace.causality.v1.Diagnosis` | Cached diagnosis with the capture's tenant and job |
| 11 | `OpenWaitSnapshot` | A serialized profile batch with an open wait and a duration lower bound |
| 12 | `RunInventory` | Expected ranks and observed member identities tied to the supplied manifest digest |
| 13 | `MergeProvenance` | Parent archive digests, missing members, detected conflicts and collection cutoff |
| 14 | `ExplanationIndex` | Optional path references to a known window, batch ID, frame ordinal and absolute frame offset |
| 15 | `ReplayReceipt` | Optional algorithm, policy, view, claimed scope and normalized result digest for a known window |
| 255 | `ArchiveIndex` | Required directory. Its own entry is omitted |

`FrameEntry` binds stream, generation, session and object ID to an ordinal and
offset. Time bounds use nanoseconds. `receive_only` entries use the local wall
clock at ingestion. Their sequence range is the recorder's ingest sequence,
independent of source event sequence numbers. Sequence bounds alone cannot prove
continuity. A zero or absent event range conveys no event-time guarantee.
Window and segment references in the metadata must match the directory.
Unknown optional kinds are reported and skipped after digest verification.
An unknown required kind, unknown mandatory flag or major version fails the read.

The default ceilings are 4 GiB per archive, 65,536 indexed frames, 8 MiB per
directory or ordinary body, 32 MiB per replay body, 50,000 events or profile
samples per body, depth 32 and 64 KiB per protobuf string. The solver imposes its
own budgets. The reader checks scope and the presence of required replay fields.
The replay service separately checks policy compatibility, the manifest and
external authorization before generating conclusions.

## Local durability and retention

[history.proto](history.proto) belongs to the recorder's private storage. It is
versioned separately from the exchange file. A private state directory binds one
writer to a tenant, job and host. History records, the delivery WAL directory and
control requests share a scope key covering those fields plus run, boot, process
generation, PID, namespace, inventory and rank. The key stays stable across
recorder restarts for the same target. Recovery quarantines private records
without a scope key and leaves earlier delivery directories untouched.

The writer syncs the pending WAL before segment
data, then syncs an offset-bound commit marker before advancing the in-memory
index and releasing the WAL. Sealed segments referenced by durable pins remain
protected during publication. The archive writer verifies the complete partial
file, publishes with exclusive rename on Linux and syncs its directory. Existing
outputs cannot be overwritten. Recovery attaches matching committed segments
and pending WAL records before sealing a post-window interrupted by a change of
scope. The archive reports that interruption as a gap. Recovery never treats a
corrupted segment as continuous evidence.

Each writer allows three failed attempts per pin across preparation, publication
and cleanup. Once the archive is verified and registered, retries only release
the pin. Exhausted pins stay protected for recovery on restart.

For rollback stop new captures, drain the writer and preserve state and any
unpublished pins. Keep a compatible reader available. Older releases can
consume supported exported bare windows. Moving an older recorder into the
current state directory is unsupported.

### Local queue in archive_and_forward mode

The collection path offers borrowed bytes to a bounded memory queue. The
worker owns a copy after admission. Offers wait up to 2 ms for the queue lock
and never perform filesystem or network I/O. Callers needing an individual
result can use `ForwardArchive::submit`. No future means admission failed.
`durable` means every local part reached a synced Spool file and directory.
`partial` reports incomplete split delivery, `failed` reports an unsuccessful
write or invalid source, and `stopped` reports an undrained memory entry.
The receipt covers local persistence only. History validation, archive
publication and remote collector acknowledgement have separate outcomes.

The local WAL budget `archive_and_forward.wal_bytes_total` defaults to 32 MiB.
One 16 MiB segment is reserved for the history WAL. The remaining bytes and
4,096 slots are shared by three FIFO queues. Profiles can occupy up to 75%,
facts up to 93.75% and outcomes the full queue. The worker visits backlogged
outcome, fact and profile queues in a 4:2:1 ratio. The memory queue has its own
`queue_bytes` limit. Local Spool payloads count against the recorder write
budget alongside segment, history WAL and publication writes. Filesystem
metadata and bounded quarantine files require additional space. Reducing the
WAL below retained records prevents startup and preserves those records.

On restart the writer verifies scope and reuses the original session, stream
and object ID. A lost queue ACK reuses the committed history record. A trigger
also requires a durable pin before local queue removal. The synced
`.forward-active` checkpoint covers the interval between local ACK and periodic
publication. If a pin already exists, recovery advances to the next interval.
An interrupted session records `previous_delivery_uncertain` because memory
admissions may have disappeared. Corrupt, conflicting and mismatched records
enter quarantine. Failed writes report `mirror_persistence_failed` and leave
the checkpoint in place. Three consecutive transient history failures stop
local ingestion and retain pending records for restart. Remote reporting owns
its own WAL, credentials and acknowledgements and remains the plan owner.

Compare `etrace_agent_mirror_accepted_total`, `durable_total`, `archived_total`
and `published_total` using the common `etrace_agent_mirror_` prefix. Admissions
count offers, durable and archived counters count parts, and publication counts
archives. Inspect `pending_bytes`, `oldest_ms`, `recovered_total`,
`quarantined_total` and `persistence_failures_total` before purging any state.

## Export for offline regression

```sh
etrace export --input incident.etrace --format regression-archive --out replay.etrace
etrace inspect --input replay.etrace --verify
etrace export --input replay.etrace --format saved-diagnosis-json --out stored.json
```

This export retains sensitive raw evidence. Keep it inside the original access
boundary. It preserves sealed inputs byte for byte, records the parent digest,
discards incoming cached diagnoses and regenerates optional diagnoses, explanation indexes and
receipts by replaying each sealed window. The index uses offsets in the new
file. Conflicting raw event identities fail the export. A missing raw reference
adds a gap. The receipt covers the per-window result before profile attachment
with diagnosis reasons, evidence references, root candidates and wait cycles
sorted, encoded as compact JSON with sorted object keys. An impact result also
includes the filter. The receipt claims unverified input and grants no trust.
The final archive ID can be recorded separately in an evaluation manifest.
The saved view reads a single producer result for the selected window ID and
checks its scope, revision and target. It works without executing the producer
rules. Its contents are untrusted and may include obsolete plans. Analysis
always solves the sealed input independently of this view.

## Pseudonymized export

```sh
etrace inspect --input incident.etrace --verify
etrace export --input incident.etrace --format redacted-archive --out regression.etrace
etrace analyze --input regression.etrace --derive --format json
```

The export uses fresh pseudonyms for each operation. It drops stack frames,
labels, trace context, plan authority, caches and sealed windows. It rebuilds
profile evidence IDs and remaps references in retained observations. The
supported fact subset covers waits, transitions, synchronization, lifecycle,
execution and observations. Other payloads become explicit gaps. The parent
digest remains for lineage. This export deliberately retains timings, numeric
measurements and generation distinctions, so it still needs a disclosure review.
It carries no verified provenance or transferable permission to run probes.

## Common coverage and immutable merge revisions

```sh
etrace merge --manifest run.json --out first.etrace
etrace merge --manifest run.json --out next.etrace \
  --previous first.etrace --previous-id "$FIRST_ARCHIVE_ID" \
  --coverage receipt.json --coverage-sha256 "$RECEIPT_SHA256"
etrace report --input next.etrace --out review.html
```

Both flag pairs are optional. Supply both flags within each selected pair. Get
`FIRST_ARCHIVE_ID` from the accepted first merge or its verified index. Pin the
SHA-256 of the independent observer's exact receipt bytes through a trusted
channel. The receipt must be independent of the pre-recording inventory.
A file digest authenticates neither the observer nor the target process.

The UTF-8 JSON document has exactly five keys. Limits are 8 MiB, 8,192
unique source instances and 8,192 gaps in total. Duplicate keys are rejected.

| Field | Contract |
| --- | --- |
| `schema` | `etrace.coverage/v1` |
| `inventory_digest` | Lowercase SHA-256 of the original run.json bytes |
| `observer` | Nonempty observer identity of at most 256 bytes |
| `received_cutoff_ns` | Positive decimal string, reference UTC nanoseconds at which the observer froze this input |
| `streams` | Nonempty list of the sources necessary for this question |

Each stream has exactly the following fields. Integers except rank are
canonical unsigned decimal strings. Timestamps fit signed 64-bit nanoseconds.

| Fields | Contract |
| --- | --- |
| `rank`, `archive_id`, `session_id` | Numeric uint32 expected rank, node archive ID and capture session |
| `source_instance`, `provider`, `epoch` | Event identity, provider and positive calibration epoch |
| `first_seq`, `last_seq`, `persisted_seq`, `closed` | Positive inclusive bounds, durable high-water mark (0 if unknown) and Boolean finality |
| `begin_ns`, `end_ns`, `uncertainty_ns` | Independently confirmed half-open interval in reference UTC and conservative positive error bound up to 60 seconds |
| `gaps` | Array of two-element arrays of begin and end timestamp strings inside the interval |

The reader checks each required source against the original capture and
calibration samples. It shifts both ends inward by the uncertainty, intersects
all required ranges and subtracts the union of outward-expanded holes.
An open source, missing sequence, reported loss, unexplained clock step or
missing authority for a required input prevents a positive intersection.
See `merge.coverage.blockers` for reasons. `received_cutoff_ns` describes the
visible input version. It cannot establish continuity. A positive result is
scoped to the declared streams, and `external_authority_required` and
`unverified_common_watermark` still apply to the run.

A revision re-reads every available member and recomputes all selected windows.
It requires unchanged inventory bytes, scope and generations. A late member can
fill an empty slot. Replacing an existing archive requires a newer receipt naming
that rank. An existing observer must stay the same and its cutoff cannot
regress. A changed receipt alone may add or withdraw evidence. Removing an
already collected rank or presenting identical inputs fails. Use a fresh output
path and keep the old archive. The new provenance lists rank inputs in rank
order, appends the prior archive ID and records changed ranks and receipt status.
The first merge has revision 1. Earlier v1 files with no revision are read as
the initial revision for this operation. Window and solver revision numbers
remain independent of this archive lineage.

The immutable archives can form branches. An external publisher must compare
the accepted parent ID before advancing a shared head. The CLI neither elects
a writer nor updates a global head. To roll back, select the previous accepted
archive ID. Retain the pinned inventories and receipts alongside both revisions.

### Observed host arrivals

When inputs contain `HOST_ARRIVAL` events, the merge command can return an
additional `host_arrivals` array in its JSON response. The archive format is
unchanged. Recompute the array by merging the original rank archives with the
same inventory. Use a fresh output path. The input inventory must name each
host boot and each recording must bind the rank, PID namespace, target PID,
process generation and inventory digest. The comparison uses global ranks
and an explicit inline member list for all-member collectives.

Each row groups one sequence namespace, sequence and attempt. The uncertainty
of each arrival is at least the maximum accepted clock error for its archive.
An interval whose upper bound reaches the largest lower bound remains a
candidate. Touching intervals are ambiguous. A unique row names the latest
rank and its event reference. `minimum_lead_ns` is the lower bound on how
much later it arrived than every other member. Incomplete rows withhold the
winner. Missing members, failed bindings, descriptor conflicts and insufficient
clock evidence can cause this result. The index retains up to 128 rounds,
16,384 events and 8 MiB of encoded arrivals. Exceeding a limit invalidates the
entire comparison with `host_arrival_limit`.

Host arrival order alone cannot establish device readiness, exposed peer
waits or a common durable watermark. It grants no authority to upgrade
`PARTIAL` or populate `peer_gpu_impact_ns`.

### Dense replay windows

The offline builder accounts for nested messages and wire tags in addition
to event count, edges and bytes. A full page is sealed before adding the next
event. A derived window that cannot fit all inputs preserves its target and
sets `truncated` and `targeted_slice`. Retain the rank archives for other
target selections. Reader limits remain in force for every page and window.

### Independent membership coverage

Use `etrace.coverage/v2` with the same pinned receipt flags. Add a sixth
top-level field `authority`. Supply these four extra fields on every stream.

| Fields | Contract |
| --- | --- |
| `stream_id`, `generation` | Capture stream and positive decimal writer generation |
| `received_seq`, `termination` | Received frontier between persisted and last, and `natural_completion` for a closed stream |

The authority carries `tenant`, `job_id`, `run_id`, `group_uuid`, `membership_epoch`,
`membership_ref`, `ownership_ref`, `begin_ns`, `end_ns` and `members`. The cut
must lie within one contiguous common interval before the receipt cutoff.
Each member supplies `rank`, `host_id`, `boot_id`, numeric `target_pid`,
`process_generation`, `generation`, `device`, `authorization_ref`, `mode`,
`owner_begin_ns` and `owner_end_ns`. Require exclusive ownership over the
entire cut and corroborating device evidence for every expected rank. Keep
the external observer separate from the producers. Authenticate the observer,
inventory and receipt digest independently of the archive.

A successful check sets `authority_checked_at_merge` on that merge invocation.
Reopening the file still requires independent verification and preserves
`portable_reverification_required`. Publication cannot confer trust on a file.

### Large merges

The reader sorts up to 50,000 events or 16 MiB of serialized rows per run,
spilling through an anonymous temporary file. Budget up to 6 GiB of combined
temporary reads and writes per job and isolate temporary storage. Run and page
counts are bounded. Each selected window still observes solver budgets.
A changed inventory, receipt or policy invalidates prior index reuse. With
at most 30 percent changed rows, verified unchanged source indices can be
reused. Gates, selected windows and execution proofs are recomputed.
`pages.read_bytes` counts scratch reads only. Treat `partition_shadow` as a
comparison result and preserve gaps when dependency closure cannot be proved.

The optional `scripts.presets revision` publisher uses a dedicated Kubernetes
Lease and verifies immutable replicas before changing the active revision.
See the preset guide for access control, deployment and rollback.
