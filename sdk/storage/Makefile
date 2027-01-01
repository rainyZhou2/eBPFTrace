CXX ?= c++
AR ?= ar
CXXFLAGS ?= -O2
OUT ?= .

.PHONY: all
all: $(OUT)/libetrace_storage_capture.a

$(OUT)/storage_capture.o: storage_capture.cpp storage_capture.h
	mkdir -p "$(OUT)"
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++20 -Wall -Wextra -Wpedantic -pthread -fPIC -c "$<" -o "$@"

$(OUT)/checkpoint_gpu.o: checkpoint_gpu.cpp checkpoint_gpu.h storage_capture.h ../cupti/etrace_activity.h
	mkdir -p "$(OUT)"
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++20 -Wall -Wextra -Wpedantic -pthread -fPIC -c "$<" -o "$@"

$(OUT)/libetrace_storage_capture.a: $(OUT)/storage_capture.o $(if $(filter Linux,$(shell uname -s)),$(OUT)/checkpoint_gpu.o)
	$(AR) rcs "$@" $^

BPF_CLANG ?= clang
.PHONY: writeback
writeback: all $(OUT)/writeback.bpf.o $(OUT)/libetrace_writeback.a

$(OUT)/writeback.bpf.o: writeback.bpf.c writeback_abi.h
	mkdir -p "$(OUT)"
	$(BPF_CLANG) -target bpfel -Wall -Werror -O2 -g -I/usr/include/$(shell $(CXX) -dumpmachine) -c "$<" -o "$@"

$(OUT)/libetrace_writeback.a: linux_writeback.cpp linux_writeback.h writeback_abi.h storage_capture.h
	mkdir -p "$(OUT)"
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++20 -Wall -Wextra -Wpedantic -pthread -fPIC -c "$<" -o "$(OUT)/writeback.o"
	$(AR) rcs "$@" "$(OUT)/writeback.o"
