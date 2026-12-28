CXX ?= c++
AR ?= ar
CXXFLAGS ?= -O2
OUT ?= .

.PHONY: all
all: $(OUT)/libetrace_storage_capture.a

$(OUT)/storage_capture.o: storage_capture.cpp storage_capture.h
	mkdir -p "$(OUT)"
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++20 -Wall -Wextra -Wpedantic -pthread -fPIC -c "$<" -o "$@"

$(OUT)/libetrace_storage_capture.a: $(OUT)/storage_capture.o
	$(AR) rcs "$@" "$<"
