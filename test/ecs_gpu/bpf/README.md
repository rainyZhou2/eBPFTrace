# BPF map capacity regression

Use this on a dedicated Linux x86-64 host with 128 possible CPUs. It creates temporary kernel maps from the same two ELF objects under both allocators. The probe disables program autoload, checks that no program was loaded and closes the objects after each case. It never attaches a probe. Allow enough memory for the largest 192 MiB budget and kernel overhead.

The original measurement used Linux 5.15, Clang 19 targeting x86 BPF, GNU C++ 13 with C++20, libbpf 1.5.0, libelf and zlib. Use a trusted checkout and development headers for those libraries. Build from the repository root into a new private directory. Omitting the commit builds only the fixed variant.

```sh
bash test/ecs_gpu/bpf/build.sh ./bin/bpf-budget 388510f1de436166a7723de555423928a5c862a4
cd bin/bpf-budget
sha256sum -c artifacts.sha256
./fixed --plan
```

The unprivileged plan checks the estimator against the local CPU count. Only the following two runs create kernel maps. Run them on the 128-CPU test host with BPF privileges and keep the CSV files and hashes.

```sh
timeout -k 2 20 ./baseline baseline > baseline.csv
timeout -k 2 20 ./fixed fixed > fixed.csv
sha256sum baseline.csv fixed.csv > results.sha256
grep '^result,' baseline.csv fixed.csv
```

The baseline must reject 64 MiB for offcpu alone and 64, 96 and 128 MiB for simultaneous offcpu and Linux collection. Both builds must accept 96 MiB for offcpu alone and 192 MiB for combined collection. The fixed build must accept all six budgets. Both builds must reject 1 MiB. Combined mode assigns half the budget to each object.

Each `result` row records the case, total allowance in bytes, estimated offcpu and Linux bytes and outcome. Each `map` row records the case, object, map name, type, flags, original capacity, requested capacity, kernel capacity, key bytes and value bytes. Linux can round per-CPU LRU freelists up to a multiple of the number of possible CPUs. The kernel capacity check accounts for that rounding. Estimated bytes do not measure resident memory or verify end-to-end Agent startup.
