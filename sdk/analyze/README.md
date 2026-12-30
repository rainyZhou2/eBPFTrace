# Offline analysis

The Linux analysis library reads untrusted files without starting a collector, opening a network connection, loading a probe, looking up live processes or requiring GPU access. Keep authorization and access to the original file in the calling application. The caller must authorize a whole archive before analysis. Use a separate low-privilege process with memory, CPU and time limits when handling submissions from other tenants.

## Build and install

Use CMake 3.25+, C++20 and the pinned dependency versions from the repository builder. The analysis profile needs Protobuf, Abseil, OpenSSL and nlohmann JSON. Set `CMAKE_TOOLCHAIN_FILE` for the installed packages. GTest is required only for tests.

```sh
cmake -S . -B build-analysis -DETRACE_BUILD_PROFILE=analysis -DETRACE_BUILD_TESTS=OFF
cmake --build build-analysis --target etrace_analyze
cmake --install build-analysis --prefix "$HOME/.local"
```

| Profile | Artifacts | Scope |
| --- | --- | --- |
| `analysis` | `libetrace_analyze.so.1`, C and C++ headers, pkg-config and CMake files | Read-only offline analysis |
| `tool` | SDK and `etrace-tool` | Local recording, doctor, offline reports, local agent, UDS control. BPF compilation needs clang, libbpf and the Linux build dependencies |
| `full` (default) | SDK and `etrace` | Adds the existing remote services, gRPC, storage and external exporters |

Use a separate build directory per profile. Build the default target before installing a CLI profile. Live capture requires a compatible Linux kernel with BTF and access to the target host PID namespace. The synthetic fixture, schema and analysis headers install alongside the SDK. Real GPU evidence still depends on [the device adapters](../../docs/gpu-adapters.md).

## Native callers

Use `find_package(eTrace CONFIG REQUIRED)` and link `eTrace::analyze`, or use `pkg-config --cflags --libs etrace-analyze`. See the standalone [C11](../../test/sdk/abi/abi.c) and [C++20](../../test/sdk/abi/client.cpp) clients. A read-only, seekable descriptor remains owned by the caller. Keep the file or borrowed bytes immutable for the synchronous call.

```cpp
#include <etrace_analyze.hpp>

std::string review(int readonly_fd) {
    etrace::analyze::Analyzer analyzer;
    auto request = analyzer.request(
        R"({"schema":"etrace.analyze/v1","mode":"exact","input_kind":"archive","timeout_ms":5000})");
    return request.file(readonly_fd);
}
```

Each request executes once. Independent requests can share a context. Release the context after creating the final request. Cancellation is idempotent and thread-safe. Join the calling and cancellation threads before releasing a request. Copy the returned bytes before calling `et_buffer_free_v1`. An error leaves the output empty. Defaults are 4 GiB per archive, 32 MiB per window, 8 MiB per result, two active requests and a 30 s deadline. Inputs and results can be limited further. The concurrency limit is 64 and the maximum deadline is 300 s. Parse limits are separate from an operating system memory limit.

[Go](go/README.md) and [Python](python/README.md) clients keep 64-bit values and unknowns distinct. The existing instrumentation SDKs publish evidence separately.

## Contracts

Use the [request schema](request.schema.json), [result schema](result.schema.json) and [archive dictionary](../../api/proto/etrace/archive/v1/README.md). A sealed `window_pb` or `impact_pb` supports exact replay only. For archives, `window` is zero-based. Default selection returns up to three targets. The top-level summary describes the first selected target and incorporates archive gaps. Inspect each member of `windows` for independent claims, reasons, and the original solver projection. A missing target yields an overview. Nanoseconds, sequence numbers and revisions use decimal strings. Unknown durations are null. A zero is a measured value.

An exact request verifies the seal and enforces policy and reader limits. Derived requests build new windows from facts. Use `--derive --target target.json` with an EventId such as `{"source_instance":"a-offcpu","sequence":"1"}`. A resource query accepts `--derive --impact filter.json` using [ImpactFilter](../../api/proto/causality/v1/diagnosis.proto). Existing sealed impact inputs retain their cutoff. Ordinary reverse checks use separately solved target views, at most three targets and eight paths. Unmatched or aggregate witnesses are reported as blockers. `probe_shadow` is an advisory score over supplied observations. No recommendation authorizes capture.

Integrity is independent of source authority. Archive claims cannot grant membership, supply trusted device authority, enable probes or publish calibrated gains. A valid file may yield `PARTIAL`. Use `--require-complete` for a strict CLI check. A regressed copy produced by `export --format regression-archive` retains sealed windows, evidence locations and replay receipts. Use `redacted-archive` for a derived, reduced archive, then analyze with `--derive`. Review residual timing and workload patterns before sharing any archive.

| C result | Meaning |
| --- | --- |
| 0 | A JSON document is available. Read `status` and `missing_evidence` |
| 1 / 2 | Invalid input / unsupported contract |
| 3 / 4 / 5 | Resource limit / cancellation / deadline |
| 6 / 7 | I/O error / internal error |
| 8 / 9 | Inflight limit / denied |

New CLI commands use 0 for usable output, 1 for I/O or internal error, 2 for input or configuration, 3 for unavailable capability or permission, 4 for budget or deadline, 5 for partial output under strict mode and 130 for interruption. Legacy commands keep their original exit codes.

Version archive, ABI, request, result, rules and metric semantics separately. Readers are released before writers. Keep compatible readers for the lifetime of stored incidents. Add optional fields within v1 and reserve retired protobuf numbers. A breaking native change requires a new SONAME. Keep the previous library available through the migration. No calendar retirement date is set.

### From local capture to analysis

The separate [Python control client](../capture/python/README.md) pins the expected Agent UID, job, capture ID and process generation. It hands a verified read-only file descriptor to `Analyzer.analyze_fd`. The analyzer requires no control credential and does not contact the agent. The Go subprocess transport forwards the same read-only descriptor and byte ceiling with `--input-fd` and `--max-input-bytes`.

On a merged archive with isolated clock domains, a request with an explicit event ID can derive a window confined to the target host. Other cross-host derivations return unsupported. Exact replay can still read each sealed input. Cached diagnoses are a separate, untrusted view available via `etrace export --format saved-diagnosis-json` on a regression archive.
