# SPDX-License-Identifier: Apache-2.0
OUT ?= ../../bin/sdk
CUDA_HOME ?= /usr/local/cuda
CUPTI_HOME ?= $(CUDA_HOME)/extras/CUPTI
CUPTI_LIB ?= -L$(CUPTI_HOME)/lib64 -L$(CUDA_HOME)/lib64 -lcupti
NCCL_HEADERS ?= /usr/local/src/nccl/ext-profiler/example
VERBS_LIB ?= -libverbs
TRAINING_CRYPTO_LIB ?= -lcrypto
TRAINING_PYTHON_INCLUDE ?= $(shell python3 -c 'import sysconfig; print(sysconfig.get_path("include"))')
CPPFLAGS += -I. -I../cupti -I../rdma
CXXFLAGS ?= -O2
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -fPIC -pthread
LDFLAGS += -pthread
.PHONY: all nccl cupti rdma training test
all: nccl cupti rdma
nccl: $(OUT)/libnccl-profiler-etrace.so
cupti: $(OUT)/libetrace-cupti.so
rdma: $(OUT)/libetrace-verbs.so
training: $(OUT)/libetrace-training.so
$(OUT):
	mkdir -p $@
$(OUT)/publisher.o: publisher.cpp publisher.h | $(OUT)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
$(OUT)/training.o: training.cpp training.h publisher.h | $(OUT)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
$(OUT)/training_binding.o: training_binding.cpp training.h | $(OUT)
	$(CXX) $(CPPFLAGS) -isystem "$(TRAINING_PYTHON_INCLUDE)" $(CXXFLAGS) -c $< -o $@
# The interpreter supplies the stable Python ABI at extension load time.
$(OUT)/libetrace-training.so: $(OUT)/publisher.o $(OUT)/training.o $(OUT)/training_binding.o
	$(CXX) -shared -Wl,--exclude-libs,ALL $(LDFLAGS) $^ $(TRAINING_CRYPTO_LIB) -o $@
$(OUT)/nccl.o: ../nccl/plugin.cpp publisher.h etrace_phases.h ../rdma/receive_probe.h | $(OUT)
	$(CXX) $(CPPFLAGS) -isystem $(NCCL_HEADERS) $(CXXFLAGS) -c $< -o $@
$(OUT)/stream_order.o: ../cupti/stream_order.cpp ../cupti/stream_order.h | $(OUT)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
$(OUT)/cupti_%.o: ../cupti/cupti_%.cpp ../cupti/cupti_codec.h ../cupti/cupti_memset.h ../cupti/cupti_coverage.h ../cupti/stream_order.h ../cupti/etrace_activity.h publisher.h | $(OUT)
	$(CXX) $(CPPFLAGS) -isystem $(CUDA_HOME)/include -isystem $(CUPTI_HOME)/include $(CXXFLAGS) -c $< -o $@
$(OUT)/verbs_tracker.o: ../rdma/verbs_tracker.cpp ../rdma/verbs_tracker.h publisher.h | $(OUT)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
$(OUT)/verbs.o: ../rdma/etrace_verbs.cpp ../rdma/etrace_verbs.h ../rdma/queue_pair.h ../rdma/verbs_tracker.h ../rdma/receive_probe.h publisher.h | $(OUT)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
$(OUT)/transport.o: ../rdma/transport.cpp ../rdma/etrace_verbs.h ../rdma/queue_pair.h ../rdma/verbs_tracker.h ../rdma/receive_probe.h publisher.h | $(OUT)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
$(OUT)/libnccl-profiler-etrace.so: $(OUT)/publisher.o $(OUT)/nccl.o
	$(CXX) -shared -Wl,-z,defs,--exclude-libs,ALL $(LDFLAGS) $^ -ldl -o $@
$(OUT)/libetrace-cupti.so: $(OUT)/publisher.o $(OUT)/stream_order.o $(OUT)/cupti_coverage.o $(OUT)/cupti_codec.o $(OUT)/cupti_memset.o $(OUT)/cupti_session.o
	$(CXX) -shared -Wl,-z,defs,-z,nodelete,--exclude-libs,ALL $(LDFLAGS) $^ $(CUPTI_LIB) -ldl -o $@
$(OUT)/libetrace-verbs.so: $(OUT)/publisher.o $(OUT)/verbs.o $(OUT)/verbs_tracker.o $(OUT)/transport.o
	$(CXX) -shared -Wl,-z,defs,--exclude-libs,ALL $(LDFLAGS) $^ $(VERBS_LIB) -o $@
$(OUT)/native_test: ../../test/sdk/native_test.cpp $(OUT)/publisher.o $(OUT)/stream_order.o $(OUT)/cupti_coverage.o $(OUT)/cupti_codec.o $(OUT)/nccl.o $(OUT)/verbs_tracker.o
	$(CXX) $(CPPFLAGS) -isystem $(CUDA_HOME)/include -isystem $(CUPTI_HOME)/include -isystem $(NCCL_HEADERS) $(CXXFLAGS) -UNDEBUG $(LDFLAGS) $^ -ldl -o $@
test: $(OUT)/native_test test-publisher test-nccl test-coverage
.PHONY: test-publisher
test-publisher: $(OUT)/publisher_test
$(OUT)/publisher_test: ../../test/sdk/publisher_test.cpp $(OUT)/publisher.o
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -UNDEBUG $(LDFLAGS) $^ -o $@
test-rdma: $(OUT)/verbs_test test-transport
test-transport: $(OUT)/transport_test
.PHONY: test-nccl
test-nccl: $(OUT)/nccl_test
$(OUT)/nccl_test: ../../test/sdk/nccl_test.cpp $(OUT)/publisher.o $(OUT)/nccl.o
	$(CXX) $(CPPFLAGS) -isystem $(NCCL_HEADERS) $(CXXFLAGS) -UNDEBUG $(LDFLAGS) \
	    -Wl,--export-dynamic-symbol=etrace_activity_nccl_enter,--export-dynamic-symbol=etrace_activity_nccl_exit $^ -ldl -o $@
.PHONY: test-coverage
test-coverage: $(OUT)/coverage_test
$(OUT)/coverage_test: ../../test/sdk/coverage_test.cpp $(OUT)/publisher.o $(OUT)/stream_order.o $(OUT)/cupti_coverage.o $(OUT)/cupti_codec.o $(OUT)/cupti_memset.o
	$(CXX) $(CPPFLAGS) -isystem $(CUDA_HOME)/include -isystem $(CUPTI_HOME)/include $(CXXFLAGS) -UNDEBUG $(LDFLAGS) $^ -o $@
test test-rdma test-transport test-nccl test-coverage test-publisher:
	@set -eu; work=$$(mktemp -d); trap 'rm -f "$$work/test.sock" "$$work/test.sock.capabilities" "$$work/membership.json" "$$work/test.sock.gpu" "$$work/test.sock.receipt" "$$work/test.sock.receipt.heartbeat" "$$work/test.sock.captured" "$$work/test.sock.incomplete" "$$work/test.sock.stale" "$$work/test.sock.incomplete.heartbeat" "$$work/test.sock.stale.heartbeat"; rmdir "$$work"' EXIT; \
	if [ "$@" = test-nccl ]; then PYTHONPATH=. python3 ../../test/sdk/gpu_registration.py "$$work"; export ETRACE_MEMBERSHIP_FILE="$$work/membership.json"; fi; \
	ETRACE_FACT_SOCKET="$$work/test.sock" ETRACE_HOST_ID=node ETRACE_JOB_ID=job ETRACE_CLOCK_ERROR_NS=1000 ETRACE_MEMBERSHIP_EPOCH=9 $<; \
	if [ "$@" = test-coverage ]; then PYTHONPATH=. python3 ../../test/sdk/gpu_registration.py "$$work" --coverage; fi

.PHONY: test-rdma test-transport
$(OUT)/transport_test: ../../test/sdk/test_transport.cpp $(OUT)/publisher.o $(OUT)/verbs.o $(OUT)/verbs_tracker.o $(OUT)/transport.o
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -UNDEBUG $(LDFLAGS) $^ $(VERBS_LIB) -o $@
$(OUT)/verbs_test: ../../test/sdk/verbs_test.cpp $(OUT)/publisher.o $(OUT)/verbs.o $(OUT)/verbs_tracker.o $(OUT)/transport.o
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -UNDEBUG $(LDFLAGS) $^ $(VERBS_LIB) -o $@
