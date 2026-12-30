# Go analysis client

The Go module is independent of the capture SDK. It targets Go 1.25 and later on Linux. The default build exposes the isolated CLI transport. Install the native SDK with its headers, shared library and `etrace-analyze.pc` to enable the in-process client.

```sh
export PKG_CONFIG_PATH=/opt/etrace/lib/pkgconfig
export LD_LIBRARY_PATH=/opt/etrace/lib
export ETRACE_TEST_ARCHIVE=/absolute/path/to/test/toolkit/golden/wait.etrace
export ETRACE_TEST_CLI=/opt/etrace/bin/etrace
go test -race -tags etrace_native ./...
go vet -tags etrace_native ./...
```

Import `github.com/rainyZhou2/eBPFTrace/sdk/analyze/go` as `etrace`. In an application built with `-tags etrace_native`, use

```go
a, err := etrace.New(etrace.Config{MaxInflight: 2})
if err != nil { return err }
defer a.Close()
result, err := a.AnalyzeFile(ctx, path, etrace.Options{
    Mode: etrace.ExactReplay, Timeout: 5 * time.Second,
})
if err != nil { return err }
fmt.Println(result.Status, result.ProvenanceVerified, result.MissingEvidence)
if wait := result.Metrics["thread_blocked_ns"]; wait != nil {
    fmt.Println("thread wait", *wait)
}
```

`AnalyzeBytes` borrows immutable input until return. The file API owns its read-only descriptor. The earlier of the context deadline and the configured timeout wins. Cancellation joins before the request handle is released. Close is idempotent and waits for current calls. Errors support `errors.Is` with a `Code`, `context.Canceled` or `context.DeadlineExceeded`.

For isolation or a pure Go client, use `etrace.NewCLI("/opt/etrace/bin/etrace", cfg)` with the same `AnalyzeFile` signature. This starts a separate process with bounded output, a deadline and a private temporary target file for explicit derivation. The child receives the validated read-only descriptor and byte limit. It requires support for `--input-fd` and `--max-input-bytes`. Inspect `*exec.ExitError` for the CLI status. There is no automatic fallback on permission or policy errors.

Both clients default to a 4 GiB archive ceiling, 8 MiB result, two concurrent calls and 30 s. Per-window limits still apply. Preserve the full `Result.Raw` JSON and per-window `Windows` for version-specific fields. `PARTIAL`, missing evidence, unverified provenance and absent metrics remain distinct. An unverified archive cannot establish authorization.
