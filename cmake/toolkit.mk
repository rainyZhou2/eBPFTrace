.PHONY: toolkit-build test-toolkit-compat test-local-no-backend test-recorder-recovery test-archive-fuzz test-local-probe test-merge-equivalence test-sdk-abi bench-toolkit-hardware

TOOLKIT_JOBS ?= 3
TOOLKIT_LOCAL_BUILD = /build/toolkit-local
TOOLKIT_BUILD = $(IN_BUILDER) sh -ec '$(CONFIGURE) -DETRACE_BUILD_PROFILE=full -DETRACE_BUILD_TESTS=ON >/dev/null && ninja -C /build -j$(TOOLKIT_JOBS)

toolkit-build:
	$(TOOLKIT_BUILD) etrace'

.PHONY: package-toolkit
package-toolkit: toolkit-build
	@mkdir -p bin
	$(IN_BUILDER) sh -ec '$(subst -B /build,-B $(TOOLKIT_LOCAL_BUILD),$(CONFIGURE)) -DETRACE_BUILD_PROFILE=tool -DETRACE_BUILD_TESTS=ON >/dev/null && ninja -C $(TOOLKIT_LOCAL_BUILD) -j$(TOOLKIT_JOBS) etrace etrace_analyze etrace_analysis_tests && $(TOOLKIT_LOCAL_BUILD)/etrace_analysis_tests && bash scripts/package-toolkit.sh /build $(TOOLKIT_LOCAL_BUILD) /src/bin $(HOST_ARCH)'

test-toolkit-compat: toolkit-build
	$(TOOLKIT_BUILD) etrace_tests etrace_replay_tests && /build/etrace_replay_tests && /build/etrace_tests --gtest_filter="Toolkit.*:Doctor*.*:App*.*:Local*.*"'
	$(IN_BUILDER) python3 test/toolkit/compat.py /build/etrace

.PHONY: test-toolkit-baseline
test-toolkit-baseline: toolkit-build
	$(TOOLKIT_BUILD) etrace_analyze'
	docker run --rm --network=none -v "$(CURDIR)":/src:ro -v $(BUILD_VOLUME):/build:ro -w /src \
		-e TOOLKIT_JOBS="$(TOOLKIT_JOBS)" -e TOOLKIT_BASELINE="$(TOOLKIT_BASELINE)" $(BUILDER) \
		bash test/toolkit/baseline.sh /build/etrace $(subst cmake -S /src -B /build,,$(CONFIGURE))

test-local-no-backend: toolkit-build
	docker run --rm --network=none --pid=host --cap-add=BPF --cap-add=PERFMON --cap-add=SYS_RESOURCE \
		-v "$(CURDIR)":/src:ro -v $(BUILD_VOLUME):/build:ro -w /src $(BUILDER) bash test/e2e/local/run.sh /build/etrace

test-recorder-recovery:
	$(TOOLKIT_BUILD) etrace_tests etrace_recorder_crash && /build/etrace_tests --gtest_filter="*History*:*Archive*" && /build/test/recorder/etrace_recorder_crash'

test-archive-fuzz: toolkit-build
	$(IN_BUILDER) python3 test/fuzz/archive.py /build/etrace test/toolkit/golden/wait.etrace

test-local-probe:
	$(TOOLKIT_BUILD) etrace_tests && /build/etrace_tests --gtest_filter="Local*.*:Adaptive*.*:FactDelivery.*:AgentControl.*"'

test-merge-equivalence: toolkit-build
	$(TOOLKIT_BUILD) etrace_merge_fixture && python3 test/merge/equivalence.py /build/etrace /build/etrace_merge_fixture'
	$(IN_BUILDER) python3 -B test/merge/paged.py /build/etrace /build/etrace_merge_fixture
	$(IN_BUILDER) python3 -B test/merge/publication.py /build/etrace /build/etrace_merge_fixture
	$(IN_BUILDER) python3 test/toolkit/compat.py /build/etrace
	python3 -m unittest discover -s benchmark/diagnosis/multihost

test-sdk-abi: toolkit-build
	$(TOOLKIT_BUILD) etrace_analyze && cd /src && bash test/sdk/abi/check.sh /build'

.PHONY: test-sdk-bindings
test-sdk-bindings: test-sdk-abi
	@test "$$(go env GOHOSTOS)" = linux
	docker run --rm --network=none -v "$(CURDIR)":/src:ro -v $(BUILD_VOLUME):/build \
		-v "$$(go env GOROOT)":/opt/go:ro -w /src $(BUILDER) \
		bash -ec 'export PATH=/opt/go/bin:$$PATH; bash test/sdk/abi/bindings.sh /build'

bench-toolkit-hardware:
	@test -n "$(ALLOCATION)" -a -n "$(WORKLOAD)" -a -n "$(ATTEMPT_DIR)" -a -n "$(ADAPTER)" -a -n "$(REFERENCE)" || { echo "set ALLOCATION, WORKLOAD, ATTEMPT_DIR, ADAPTER and REFERENCE for an authorized run"; exit 3; }
	python3 benchmark/diagnosis/multihost/plan.py "$(ALLOCATION)" "$(WORKLOAD)" "$(ATTEMPT_DIR)" --timeout 900
	python3 benchmark/diagnosis/multihost/launch.py "$(ALLOCATION)" "$(ATTEMPT_DIR)" --adapter "$(ADAPTER)"
	python3 benchmark/diagnosis/multihost/collect.py "$(ATTEMPT_DIR)"
	python3 benchmark/diagnosis/multihost/observer.py "$(REFERENCE)" "$(ATTEMPT_DIR)/manifest.json"
	python3 benchmark/diagnosis/multihost/evaluate.py "$(ATTEMPT_DIR)" "$(REFERENCE)/observations.json"
