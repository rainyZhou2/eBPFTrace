# Offline regression checks

Use a private directory and a new destination for every export. The parent archive stays immutable. Select one execution window with `--window N` if the source contains several. These transformations reject impact windows and merged archives. The original `regression-archive` export still replays every sealed window.

```sh
etrace export --input incident.etrace --window 0 --format minimized-archive --out small.etrace
etrace export --input small.etrace --format negative-archive --remove-evidence release.json --out missing.etrace
etrace compare --rule-diff --before small.etrace --after missing.etrace
etrace export --input small.etrace --format reruled-archive --rules execution-v2 --reason 'Review lock binding' --out reviewed.etrace
etrace compare --rule-diff --before small.etrace --after reviewed.etrace
```

For the negative case supply a real prerequisite EventId in ProtoJSON, such as `{"source_instance":"handoff","sequence":"1"}`. The exporter requires a confirmed dependency, removes the specified proof from both the window and raw facts, then checks that the relation is no longer confirmed. An invalid selection, a surviving alternative proof or an inconclusive truncated replay leaves no new archive. Profile-backed observations require their raw profile and cannot be removed independently.

Minimization attempts up to 16 groups or combinations of groups. It retains linked actors and resources, referenced events, lifecycle and sequence context, gates, coverage and counterevidence. Each successful removal preserves the recomputed diagnosis except for the revision and accepted event count. This bounded search can retain extra facts. The output still contains private data. Use the separate redaction workflow before distribution.

The optional replay receipt records the parent archive, exact parent window digest, revision, requested operation and reason. The rule comparison preserves duplicate edges and ordered path nodes, separates changes in evidence grade from withdrawals, and keeps missing durations distinct from measured zero. Check `same_evidence_and_budget` before attributing a difference to rules. If the old rules cannot run, the comparison can show a scope-matched saved diagnosis with its replay receipt as `unverified_saved_diagnosis`. The candidate must execute locally.

## Verifying a cross-host cut

```sh
etrace merge --manifest run.json --coverage observation.json --coverage-sha256 "$TRUSTED_RECEIPT_SHA256" --out merged.etrace
```

Get the digest through an independent trusted channel. A digest supplied by the archive producer cannot establish authority. The pin binds the exact external receipt bytes. It does not authenticate the observer by itself.

The existing `etrace.coverage/v1` receipt checks declared streams only. Version `etrace.coverage/v2` binds the same inventory digest, observer, receiving cutoff and streams, and adds the following required information.

- Each stream adds `stream_id`, frame `generation`, `received_seq` and `termination`. For verification the source must have closed naturally with `termination` set to `natural_completion` and matching last, received and persisted sequences.
- The top-level `authority` object records `tenant`, `job_id`, `run_id`, `group_uuid`, `membership_epoch`, `membership_ref`, `ownership_ref`, `begin_ns`, `end_ns` and `members`.
- Each member supplies `rank`, `host_id`, `boot_id`, `process_generation`, `target_pid`, `device`, `generation`, `authorization_ref`, `owner_begin_ns`, `owner_end_ns` and `mode`. Rank and PID are JSON integers. Use decimal strings for sequences, generations and nanoseconds. This format verifies one exclusive device per rank with `mode` set to `exclusive`. See the [executable fixture](../test/merge/equivalence.py) for the complete document.

The merge response reports `authority_checked_at_merge` for the requested half-open interval only. The entire interval must fit within one common span after clock error and holes are deducted. The merge remains partial for claims outside that scope. Reopening a file cannot grant trust. Repeat the merge with the original node archives and independent pin to recheck the evidence. No check here establishes protocol progress or GPU savings.
