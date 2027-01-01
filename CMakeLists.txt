cmake_minimum_required(VERSION 3.25)
project(etrace LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

set(ETRACE_VERSION "dev" CACHE STRING "Version reported by `etrace version`")
option(ETRACE_BUILD_TESTS "Build unit tests" ON)
set(ETRACE_SANITIZE "" CACHE STRING "Sanitizers to enable, e.g. address,undefined or thread")

set(ETRACE_BUILD_PROFILE "full" CACHE STRING "Build analysis, tool or full distribution")
set_property(CACHE ETRACE_BUILD_PROFILE PROPERTY STRINGS analysis tool full)
if(NOT ETRACE_BUILD_PROFILE MATCHES "^(analysis|tool|full)$")
  message(FATAL_ERROR "Unknown ETRACE_BUILD_PROFILE")
endif()
if(ETRACE_BUILD_PROFILE STREQUAL "full")
  set(ETRACE_FULL ON)
endif()
find_package(protobuf CONFIG REQUIRED)
find_package(absl CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)

set(ETRACE_WARNINGS -Wall -Wextra -Wno-missing-field-initializers)
if(ETRACE_SANITIZE)
  add_compile_options(-fsanitize=${ETRACE_SANITIZE} -fno-omit-frame-pointer)
  add_link_options(-fsanitize=${ETRACE_SANITIZE})
endif()

function(etrace_library name)
  cmake_parse_arguments(L "" "" "SOURCES;DEPS" ${ARGN})
  add_library(${name} STATIC ${L_SOURCES})
  target_include_directories(${name} PUBLIC ${CMAKE_SOURCE_DIR}/src)
  target_compile_options(${name} PRIVATE ${ETRACE_WARNINGS})
  target_link_libraries(${name} PUBLIC ${L_DEPS})
endfunction()

# etrace_embed(<target-var> <namespace> <symbol> <input>) generates a source
# exposing the input bytes as `const std::string_view <namespace>::<symbol>`.
function(etrace_embed out_var namespace symbol input)
  set(output ${CMAKE_BINARY_DIR}/embed/${symbol}.cpp)
  add_custom_command(
    OUTPUT ${output}
    COMMAND ${CMAKE_COMMAND} -DINPUT=${input} -DOUTPUT=${output} -DNAMESPACE=${namespace} -DSYMBOL=${symbol}
            -P ${CMAKE_SOURCE_DIR}/cmake/embed.cmake
    DEPENDS ${input} ${CMAKE_SOURCE_DIR}/cmake/embed.cmake
    VERBATIM)
  set(${out_var} ${output} PARENT_SCOPE)
endfunction()

# Wire contract.
set(PROTO_DIR ${CMAKE_SOURCE_DIR}/api/proto)
set(PROTO_OUT ${CMAKE_BINARY_DIR}/gen)
file(MAKE_DIRECTORY ${PROTO_OUT})
set(CAUSALITY_PROTO_DIR ${PROTO_DIR}/causality/v1)
set(CAUSALITY_PROTO_OUT ${PROTO_OUT}/causality/v1)
set(CAUSALITY_PROTO_FILES)
set(CAUSALITY_PROTO_SRCS)
set(CAUSALITY_PROTO_HEADERS)
foreach(name events diagnosis service)
  list(APPEND CAUSALITY_PROTO_FILES ${CAUSALITY_PROTO_DIR}/${name}.proto)
  list(APPEND CAUSALITY_PROTO_SRCS ${CAUSALITY_PROTO_OUT}/${name}.pb.cc)
  list(APPEND CAUSALITY_PROTO_HEADERS ${CAUSALITY_PROTO_OUT}/${name}.pb.h)
endforeach()
add_custom_command(
  OUTPUT ${CAUSALITY_PROTO_SRCS} ${CAUSALITY_PROTO_HEADERS}
  COMMAND $<TARGET_FILE:protobuf::protoc> -I ${PROTO_DIR} --cpp_out=${PROTO_OUT} ${CAUSALITY_PROTO_FILES}
  DEPENDS ${CAUSALITY_PROTO_FILES}
  VERBATIM)
add_custom_command(
  OUTPUT ${CAUSALITY_PROTO_OUT}/shadow.pb.cc ${CAUSALITY_PROTO_OUT}/shadow.pb.h
  COMMAND $<TARGET_FILE:protobuf::protoc> -I ${PROTO_DIR} --cpp_out=${PROTO_OUT} ${CAUSALITY_PROTO_DIR}/shadow.proto
  DEPENDS ${CAUSALITY_PROTO_DIR}/shadow.proto ${CAUSALITY_PROTO_FILES}
  VERBATIM)
set(PARTITION_PROTO causality/v2/partition)
add_custom_command(
  OUTPUT ${PROTO_OUT}/${PARTITION_PROTO}.pb.cc ${PROTO_OUT}/${PARTITION_PROTO}.pb.h
  COMMAND $<TARGET_FILE:protobuf::protoc> -I ${PROTO_DIR} --cpp_out=${PROTO_OUT} ${PROTO_DIR}/${PARTITION_PROTO}.proto
  DEPENDS ${PROTO_DIR}/${PARTITION_PROTO}.proto
  VERBATIM)
add_library(etrace_causality_proto STATIC ${PROTO_OUT}/${PARTITION_PROTO}.pb.cc ${CAUSALITY_PROTO_SRCS} ${CAUSALITY_PROTO_OUT}/shadow.pb.cc)
target_include_directories(etrace_causality_proto PUBLIC ${PROTO_OUT})
target_link_libraries(etrace_causality_proto PUBLIC protobuf::libprotobuf)
function(etrace_messages target)
  set(inputs)
  set(outputs)
  foreach(stem IN LISTS ARGN)
    list(APPEND inputs ${PROTO_DIR}/${stem}.proto)
    list(APPEND outputs ${PROTO_OUT}/${stem}.pb.h ${PROTO_OUT}/${stem}.pb.cc)
  endforeach()
  add_custom_command(OUTPUT ${outputs}
    COMMAND $<TARGET_FILE:protobuf::protoc> -I ${PROTO_DIR} --cpp_out=${PROTO_OUT} ${inputs}
    DEPENDS ${inputs} ${CAUSALITY_PROTO_FILES} VERBATIM)
  add_library(${target} STATIC ${outputs})
  target_include_directories(${target} PUBLIC ${PROTO_OUT})
  target_link_libraries(${target} PUBLIC protobuf::libprotobuf)
endfunction()

etrace_messages(etrace_ingest_proto etrace/v1/ingest)
target_link_libraries(etrace_ingest_proto PUBLIC etrace_causality_proto)
etrace_messages(etrace_archive_proto etrace/archive/v1/archive etrace/archive/v1/history)

etrace_library(etrace_digest SOURCES src/platform/digest.cpp DEPS OpenSSL::Crypto)
etrace_library(etrace_clock SOURCES src/platform/time.cpp)
etrace_library(etrace_causality
  SOURCES src/core/causality/facts.cpp src/core/causality/evidence.cpp src/core/causality/clock.cpp src/core/causality/trigger_validation.cpp
          src/core/causality/requirements.cpp src/core/causality/epoch_ledger.cpp
          src/core/causality/rolling_budget.cpp src/core/causality/admission_plan.cpp
          src/causality/workload_graph.cpp src/causality/solver_policy.cpp src/causality/incremental.cpp src/causality/report.cpp src/causality/replay.cpp src/causality/replay_evidence.cpp src/causality/window.cpp src/causality/rules.cpp src/causality/discovery.cpp src/causality/collective_graph.cpp src/causality/resource_graph.cpp
          src/causality/checkpoint_gpu.cpp
          src/causality/partition/frontier.cpp src/causality/partition/run.cpp
          src/causality/partition/window_graph.cpp src/causality/partition/shard.cpp src/causality/partition/execution.cpp src/causality/partition/components.cpp src/causality/partition/collective_reduction.cpp src/causality/partition/invalidation.cpp
          src/causality/manifest.cpp src/causality/stage_replay.cpp src/causality/interval_bounds.cpp src/causality/engine.cpp src/causality/impact.cpp src/causality/impact_delay.cpp
          src/analysis/collective.cpp src/analysis/membership.cpp src/analysis/critical_path.cpp src/analysis/stall.cpp src/analysis/device_coverage.cpp src/analysis/nccl_evidence.cpp src/analysis/workload.cpp src/analysis/transfer.cpp src/analysis/storage_io.cpp src/analysis/topology.cpp
          src/analysis/probe_plan.cpp src/analysis/probe_plan_feedback.cpp src/analysis/probe_shadow.cpp
          src/causality/attribution_path.cpp src/causality/attribution_gates.cpp src/causality/explanation.cpp src/core/causality/common_coverage.cpp
          src/analysis/measurement.cpp src/analysis/probe_cost.cpp src/analysis/counterfactual.cpp src/analysis/validation/holdout.cpp src/analysis/chakra.cpp
  DEPS etrace_digest etrace_causality_proto absl::flat_hash_map absl::flat_hash_set)
etrace_library(etrace_model SOURCES src/model/model.cpp src/model/offcpu_evidence.cpp src/model/resource_attributes.cpp
  DEPS etrace_clock etrace_digest)
etrace_library(etrace_wire SOURCES src/wire/wire.cpp DEPS etrace_model etrace_ingest_proto)
etrace_library(etrace_coordinator SOURCES src/coordinator/grant_store.cpp DEPS etrace_causality)
etrace_library(etrace_replay SOURCES src/toolkit/replay_service.cpp DEPS etrace_causality)
include(cmake/analysis.cmake)
if(ETRACE_BUILD_PROFILE STREQUAL "analysis")
  return()
endif()

find_package(yaml-cpp CONFIG REQUIRED)
find_package(prometheus-cpp CONFIG REQUIRED)
find_package(ZLIB REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(LIBBPF REQUIRED libbpf)

add_library(etrace_libbpf INTERFACE)
target_include_directories(etrace_libbpf INTERFACE ${LIBBPF_STATIC_INCLUDE_DIRS})
target_link_libraries(etrace_libbpf INTERFACE ${LIBBPF_STATIC_LDFLAGS})

if(ETRACE_FULL)
# platform/grpc.cpp uses grpc::experimental::InMemoryCertificateProvider and
# IdentityKeyOrSignerCertPair, added in gRPC 1.80. Distribution gRPC (for
# example Debian 13's 1.51) is too old; build with the builder image.
find_package(gRPC 1.80 CONFIG REQUIRED)
find_package(httplib CONFIG REQUIRED)
# clickhouse-cpp ships no CMake package in vcpkg; link its archive and the
# libraries it was built against.
find_path(CLICKHOUSE_INCLUDE_DIR clickhouse/client.h REQUIRED)
find_library(CLICKHOUSE_LIB clickhouse-cpp-lib REQUIRED)
find_library(CITYHASH_LIB cityhash REQUIRED)
find_library(LZ4_LIB lz4 REQUIRED)
find_library(ZSTD_LIB zstd REQUIRED)
add_library(etrace_clickhouse_cpp INTERFACE)
target_include_directories(etrace_clickhouse_cpp INTERFACE ${CLICKHOUSE_INCLUDE_DIR})
target_link_libraries(etrace_clickhouse_cpp INTERFACE ${CLICKHOUSE_LIB} ${CITYHASH_LIB} ${LZ4_LIB} ${ZSTD_LIB} absl::int128 OpenSSL::SSL OpenSSL::Crypto)

set(PROTO_SRCS ${PROTO_OUT}/etrace/v1/ingest.grpc.pb.cc)
add_custom_command(
  OUTPUT ${PROTO_SRCS} ${PROTO_OUT}/etrace/v1/ingest.grpc.pb.h
  COMMAND $<TARGET_FILE:protobuf::protoc> -I ${PROTO_DIR} --grpc_out=${PROTO_OUT}
          --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin> ${PROTO_DIR}/etrace/v1/ingest.proto
  DEPENDS ${PROTO_DIR}/etrace/v1/ingest.proto ${CAUSALITY_PROTO_FILES}
  VERBATIM)
add_library(etrace_proto STATIC ${PROTO_SRCS})
target_include_directories(etrace_proto PUBLIC ${PROTO_OUT})
target_link_libraries(etrace_proto PUBLIC etrace_ingest_proto protobuf::libprotobuf gRPC::grpc++)

set(OTLP_MSG_PROTOS
  etrace/interop/tempo.proto
  opentelemetry/proto/common/v1/common.proto
  opentelemetry/proto/resource/v1/resource.proto
  opentelemetry/proto/trace/v1/trace.proto
  opentelemetry/proto/profiles/v1development/profiles.proto)
set(OTLP_SVC_PROTOS
  opentelemetry/proto/collector/trace/v1/trace_service.proto
  opentelemetry/proto/collector/profiles/v1development/profiles_service.proto)
set(OTLP_PROTO_INPUTS)
set(OTLP_PROTO_SRCS)
set(OTLP_PROTO_HEADERS)
foreach(rel ${OTLP_MSG_PROTOS})
  string(REGEX REPLACE "\\.proto$" "" stem ${rel})
  list(APPEND OTLP_PROTO_INPUTS ${PROTO_DIR}/${rel})
  list(APPEND OTLP_PROTO_SRCS ${PROTO_OUT}/${stem}.pb.cc)
  list(APPEND OTLP_PROTO_HEADERS ${PROTO_OUT}/${stem}.pb.h)
endforeach()
set(OTLP_SVC_INPUTS)
set(OTLP_SVC_SRCS)
set(OTLP_SVC_HEADERS)
foreach(rel ${OTLP_SVC_PROTOS})
  string(REGEX REPLACE "\\.proto$" "" stem ${rel})
  list(APPEND OTLP_SVC_INPUTS ${PROTO_DIR}/${rel})
  list(APPEND OTLP_SVC_SRCS ${PROTO_OUT}/${stem}.pb.cc ${PROTO_OUT}/${stem}.grpc.pb.cc)
  list(APPEND OTLP_SVC_HEADERS ${PROTO_OUT}/${stem}.pb.h ${PROTO_OUT}/${stem}.grpc.pb.h)
endforeach()
add_custom_command(
  OUTPUT ${OTLP_PROTO_SRCS} ${OTLP_PROTO_HEADERS}
  COMMAND $<TARGET_FILE:protobuf::protoc> -I ${PROTO_DIR} --cpp_out=${PROTO_OUT} ${OTLP_PROTO_INPUTS}
  DEPENDS ${OTLP_PROTO_INPUTS}
  VERBATIM)
add_custom_command(
  OUTPUT ${OTLP_SVC_SRCS} ${OTLP_SVC_HEADERS}
  COMMAND $<TARGET_FILE:protobuf::protoc> -I ${PROTO_DIR} --cpp_out=${PROTO_OUT} --grpc_out=${PROTO_OUT}
          --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin> ${OTLP_SVC_INPUTS}
  DEPENDS ${OTLP_SVC_INPUTS} ${OTLP_PROTO_INPUTS}
  VERBATIM)
add_library(etrace_otlp_proto STATIC ${OTLP_PROTO_SRCS} ${OTLP_SVC_SRCS})
target_include_directories(etrace_otlp_proto PUBLIC ${PROTO_OUT})
target_link_libraries(etrace_otlp_proto PUBLIC protobuf::libprotobuf gRPC::grpc++)
etrace_embed(UI_INDEX etrace::query::ui::assets index_html ${CMAKE_SOURCE_DIR}/src/query/ui/index.html)
etrace_embed(CAUSE_JS etrace::query::ui::assets causality_js ${CMAKE_SOURCE_DIR}/src/query/ui/causality.js)
etrace_embed(LINKS_JS etrace::query::ui::assets links_js ${CMAKE_SOURCE_DIR}/src/query/ui/links.js)
etrace_embed(UI_JS etrace::query::ui::assets app_js ${CMAKE_SOURCE_DIR}/src/query/ui/app.js)
etrace_embed(UI_CSS etrace::query::ui::assets app_css ${CMAKE_SOURCE_DIR}/src/query/ui/app.css)
endif()

# BPF programs, compiled for the build host's architecture and embedded.
if(CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64")
  set(BPF_ARCH arm64)
else()
  set(BPF_ARCH x86)
endif()
set(BPF_SRC ${CMAKE_SOURCE_DIR}/src/agent/source/offcpu/bpf/offcpu.bpf.c)
set(BPF_GPU_CONTEXT ${CMAKE_SOURCE_DIR}/src/agent/source/offcpu/bpf/gpu_context.bpf.h
                    ${CMAKE_SOURCE_DIR}/src/agent/source/offcpu/bpf/rate_limit.h
                    ${CMAKE_SOURCE_DIR}/src/agent/source/offcpu/bpf/sampling_decision.h)
set(BPF_CLANG clang CACHE STRING "clang used for BPF programs")
execute_process(COMMAND uname -m OUTPUT_VARIABLE HOST_MACHINE OUTPUT_STRIP_TRAILING_WHITESPACE)
set(BPF_CFLAGS -g -O2 -Wall -Werror -target bpfel -D__TARGET_ARCH_${BPF_ARCH} -I/usr/include/${HOST_MACHINE}-linux-gnu)
set(BPF_FP ${CMAKE_BINARY_DIR}/bpf/offcpu_${BPF_ARCH}.bpf.o)
set(BPF_DWARF ${CMAKE_BINARY_DIR}/bpf/offcpu_dwarf_${BPF_ARCH}.bpf.o)
# Task storage variants keep per-thread state in task local storage and use
# fetching atomics, so they need -mcpu=v3 (Linux 5.12); the agent only loads
# them where the kernel allocates that storage safely in any context.
set(BPF_FP_TS ${CMAKE_BINARY_DIR}/bpf/offcpu_ts_${BPF_ARCH}.bpf.o)
set(BPF_DWARF_TS ${CMAKE_BINARY_DIR}/bpf/offcpu_dwarf_ts_${BPF_ARCH}.bpf.o)
set(BPF_TS_FLAGS -mcpu=v3 -DETRACE_TASK_STORAGE)
file(MAKE_DIRECTORY ${CMAKE_BINARY_DIR}/bpf)
add_custom_command(OUTPUT ${BPF_FP} COMMAND ${BPF_CLANG} ${BPF_CFLAGS} -c ${BPF_SRC} -o ${BPF_FP} DEPENDS ${BPF_SRC} ${BPF_GPU_CONTEXT} VERBATIM)
add_custom_command(OUTPUT ${BPF_DWARF} COMMAND ${BPF_CLANG} ${BPF_CFLAGS} -DETRACE_DWARF_UNWIND -c ${BPF_SRC} -o ${BPF_DWARF}
                   DEPENDS ${BPF_SRC} ${BPF_GPU_CONTEXT} VERBATIM)
add_custom_command(OUTPUT ${BPF_FP_TS} COMMAND ${BPF_CLANG} ${BPF_CFLAGS} ${BPF_TS_FLAGS} -c ${BPF_SRC} -o ${BPF_FP_TS}
                   DEPENDS ${BPF_SRC} ${BPF_GPU_CONTEXT} VERBATIM)
add_custom_command(OUTPUT ${BPF_DWARF_TS}
                   COMMAND ${BPF_CLANG} ${BPF_CFLAGS} ${BPF_TS_FLAGS} -DETRACE_DWARF_UNWIND -c ${BPF_SRC} -o ${BPF_DWARF_TS}
                   DEPENDS ${BPF_SRC} ${BPF_GPU_CONTEXT} VERBATIM)
etrace_embed(BPF_FP_SRC etrace::agent::offcpu::objects offcpu_fp ${BPF_FP})
etrace_embed(BPF_DWARF_SRC etrace::agent::offcpu::objects offcpu_dwarf ${BPF_DWARF})
etrace_embed(BPF_FP_TS_SRC etrace::agent::offcpu::objects offcpu_fp_ts ${BPF_FP_TS})
etrace_embed(BPF_DWARF_TS_SRC etrace::agent::offcpu::objects offcpu_dwarf_ts ${BPF_DWARF_TS})

set(LINUX_SOURCE ${CMAKE_SOURCE_DIR}/src/agent/source/linux)
set(LINUX_BPF ${CMAKE_BINARY_DIR}/bpf/linux_${BPF_ARCH}.bpf.o)
add_custom_command(OUTPUT ${LINUX_BPF}
  COMMAND ${BPF_CLANG} ${BPF_CFLAGS} -c ${LINUX_SOURCE}/linux.bpf.c -o ${LINUX_BPF}
  DEPENDS ${LINUX_SOURCE}/linux.bpf.c ${LINUX_SOURCE}/abi.h VERBATIM)
etrace_embed(LINUX_BPF_SRC etrace::agent::linux_source::objects linux_core ${LINUX_BPF})

etrace_library(etrace_local_platform
  SOURCES src/platform/log.cpp src/platform/config.cpp src/platform/backoff.cpp src/platform/spool.cpp
          src/platform/lifecycle.cpp src/platform/flags.cpp src/platform/telemetry.cpp
          src/platform/ratelimit.cpp src/platform/compress.cpp src/platform/json_record.cpp
  DEPS etrace_clock etrace_digest yaml-cpp::yaml-cpp nlohmann_json::nlohmann_json prometheus-cpp::core ZLIB::ZLIB)
etrace_library(etrace_storage SOURCES src/storage/storage.cpp src/storage/memory/memory.cpp src/storage/window_stream.cpp DEPS etrace_model etrace_local_platform)
etrace_library(etrace_profile SOURCES src/query/flame.cpp src/query/pprof.cpp src/query/json.cpp src/query/service.cpp
  DEPS etrace_storage)
if(ETRACE_FULL)
etrace_library(etrace_platform
  SOURCES src/platform/url.cpp src/platform/tls.cpp src/platform/http.cpp src/platform/admin.cpp
          src/platform/grpc.cpp src/platform/auth.cpp
  DEPS etrace_local_platform httplib::httplib gRPC::grpc++ OpenSSL::SSL)
etrace_library(etrace_storage_clickhouse
  SOURCES src/storage/clickhouse/clickhouse.cpp src/storage/clickhouse/schema.cpp src/storage/clickhouse/causality.cpp src/storage/clickhouse/fact_writer.cpp
          src/storage/clickhouse/routing.cpp src/storage/clickhouse/publication.cpp src/storage/clickhouse/window.cpp src/storage/clickhouse/topology.cpp
  DEPS etrace_platform etrace_storage etrace_clickhouse_cpp etrace_causality_proto)
etrace_library(etrace_storage_drivers SOURCES src/storage/drivers.cpp DEPS etrace_storage etrace_storage_clickhouse)
etrace_library(etrace_tracing SOURCES src/tracing/tracing.cpp src/tracing/jaeger.cpp src/tracing/tempo.cpp src/tracing/storage_backend.cpp DEPS etrace_platform etrace_storage etrace_otlp_proto)
etrace_library(etrace_query
  SOURCES src/query/http.cpp
          src/query/auth.cpp src/query/calibration.cpp src/query/simulation.cpp src/query/impact.cpp
          src/query/site_directory.cpp src/query/diagnosis.cpp src/query/evidence_health.cpp src/query/original_wait.cpp src/query/ui.cpp ${UI_INDEX} ${UI_JS} ${LINKS_JS} ${CAUSE_JS} ${UI_CSS}
  DEPS etrace_profile etrace_tracing etrace_causality)
etrace_library(etrace_collector
  SOURCES src/collector/service.cpp src/collector/grpc.cpp src/collector/otlp.cpp src/collector/auth.cpp src/collector/causality/admission.cpp src/collector/causality/quota_slot.cpp src/collector/causality/legacy.cpp src/collector/causality/capture.cpp src/collector/causality/plan_quota.cpp
  DEPS etrace_platform etrace_proto etrace_storage etrace_wire etrace_causality etrace_coordinator etrace_otlp_proto)
endif()

etrace_library(etrace_symbol
  SOURCES src/symbol/elf.cpp src/symbol/table.cpp src/symbol/resolver.cpp src/symbol/debug_config.cpp
  DEPS etrace_local_platform)
if(ETRACE_FULL)
  target_sources(etrace_symbol PRIVATE src/symbol/debuginfod.cpp)
  target_link_libraries(etrace_symbol PUBLIC etrace_platform)
else()
  target_sources(etrace_symbol PRIVATE src/symbol/local_debug.cpp)
endif()
etrace_library(etrace_unwind SOURCES src/unwind/unwind.cpp src/unwind/sframe.cpp src/unwind/cpython.cpp DEPS etrace_symbol)
etrace_library(etrace_agent
  SOURCES src/agent/pipeline.cpp src/agent/plugins.cpp src/agent/policy.cpp
          src/agent/policy/capture.cpp src/agent/source/time_sync.cpp src/agent/policy/cai.cpp src/agent/policy/control_loop.cpp src/agent/policy/cluster_profile.cpp src/agent/policy/session_budget.cpp src/agent/policy/node_budget.cpp src/agent/policy/node_arbiter.cpp src/agent/policy/host_budget.cpp src/agent/policy/host_monitor.cpp src/agent/delivery/flow_control.cpp
          src/agent/delivery/dispatch.cpp src/agent/delivery/priority_queues.cpp
          src/agent/processor/container.cpp src/agent/processor/symbolize.cpp src/agent/processor/symbol_cache.cpp
          src/agent/source/capability.cpp src/agent/source/fact_pipeline.cpp
          src/agent/fact_options.cpp src/agent/fact_runtime.cpp
          src/agent/freeze_file.cpp
          src/agent/source/sdk_socket.cpp src/agent/source/latency_frame.cpp src/agent/source/sdk_streams.cpp src/agent/source/process_scope.cpp
          src/agent/source/linux/attribution.cpp src/agent/source/linux/decoder.cpp src/agent/source/linux/cgroup.cpp src/agent/source/linux/source.cpp src/agent/source/linux/targets.cpp
          ${LINUX_BPF_SRC}
          src/agent/source/scheduler/state_machine.cpp src/agent/source/scheduler/quota_source.cpp
          src/agent/source/synchronization/futex_lock.cpp src/agent/source/memory/vm_reclaim.cpp
          src/agent/source/block/blk_io.cpp src/agent/source/rdma/verbs_rdma.cpp
          src/agent/source/gpu/cuda_semantics.cpp
          src/agent/source/offcpu/options.cpp src/agent/source/offcpu/budget.cpp src/agent/source/offcpu/decode.cpp src/agent/source/offcpu/bpf_object.cpp
          src/agent/source/offcpu/uprobes.cpp src/agent/source/offcpu/gpu.cpp src/agent/source/offcpu/unwinder.cpp
          src/agent/source/offcpu/python_unwinder.cpp src/agent/source/offcpu/source.cpp
          ${BPF_FP_SRC} ${BPF_DWARF_SRC} ${BPF_FP_TS_SRC} ${BPF_DWARF_TS_SRC}
  DEPS etrace_wire etrace_profile etrace_symbol etrace_unwind etrace_libbpf etrace_causality)
if(ETRACE_FULL)
  target_sources(etrace_agent PRIVATE src/agent/exporter/plugins.cpp src/agent/exporter/grpc.cpp
    src/agent/exporter/pyroscope.cpp src/agent/exporter/otlp.cpp src/agent/exporter/otlp_delivery.cpp
    src/agent/session_runtime.cpp src/agent/control_server.cpp src/agent/bindings.cpp)
  target_link_libraries(etrace_agent PUBLIC etrace_proto etrace_query etrace_otlp_proto)
else()
  target_compile_definitions(etrace_agent PRIVATE ETRACE_LOCAL_ONLY)
endif()
etrace_library(etrace_doctor
  SOURCES src/doctor/checks.cpp src/doctor/session.cpp src/doctor/report.cpp src/doctor/render.cpp
  DEPS etrace_agent etrace_profile)
etrace_library(etrace_app
  SOURCES src/app/common.cpp src/app/doctor.cpp src/app/causality.cpp
  DEPS etrace_agent etrace_doctor etrace_replay)
if(ETRACE_FULL)
etrace_library(etrace_graph_worker
  SOURCES src/graph_worker/batch.cpp src/graph_worker/window_work.cpp src/graph_worker/shard_work.cpp src/graph_worker/publication.cpp src/graph_worker/device_inventory.cpp src/graph_worker/worker.cpp src/graph_worker/shadow.cpp src/graph_worker/evidence_metrics.cpp src/graph_worker/lease.cpp src/graph_worker/heartbeat.cpp src/graph_worker/k8s_lease.cpp src/graph_worker/request_trace.cpp src/graph_worker/adaptive_poll.cpp src/graph_worker/read_coalescer.cpp src/graph_worker/wake_hint.cpp
  DEPS etrace_causality etrace_platform)
target_sources(etrace_app PRIVATE src/app/agent.cpp src/app/collector.cpp src/app/migrate.cpp src/app/query.cpp
  src/app/graph_worker.cpp src/app/causality_push.cpp)
target_link_libraries(etrace_app PUBLIC etrace_collector etrace_query etrace_storage_drivers etrace_graph_worker)
endif()

target_compile_definitions(etrace_app PRIVATE ETRACE_VERSION="${ETRACE_VERSION}")

add_executable(etrace src/main.cpp)
install(TARGETS etrace RUNTIME DESTINATION bin COMPONENT runtime)
target_compile_options(etrace PRIVATE ${ETRACE_WARNINGS})
target_link_libraries(etrace PRIVATE etrace_app -static-libstdc++ -static-libgcc)

if(NOT ETRACE_FULL)
  target_compile_definitions(etrace PRIVATE ETRACE_LOCAL_ONLY)
  set_target_properties(etrace PROPERTIES OUTPUT_NAME etrace-tool)
endif()

if(ETRACE_BUILD_TESTS AND ETRACE_FULL)
  enable_testing()
  find_package(GTest CONFIG REQUIRED)
  file(GLOB TEST_SRCS CONFIGURE_DEPENDS ${CMAKE_SOURCE_DIR}/test/unit/*.cpp)
  add_executable(etrace_tests ${TEST_SRCS} sdk/cupti/stream_order.cpp sdk/framework/publisher.cpp)
  target_include_directories(etrace_tests PRIVATE sdk/cupti)
  target_compile_options(etrace_tests PRIVATE ${ETRACE_WARNINGS})
  target_compile_definitions(etrace_tests PRIVATE ETRACE_SOURCE_DIR="${CMAKE_SOURCE_DIR}"
                             ETRACE_BPF_FP_OBJECT="${BPF_FP}" ETRACE_BPF_DWARF_OBJECT="${BPF_DWARF}"
                             ETRACE_BPF_FP_TS_OBJECT="${BPF_FP_TS}" ETRACE_BPF_DWARF_TS_OBJECT="${BPF_DWARF_TS}")
  target_link_libraries(etrace_tests PRIVATE etrace_app GTest::gtest GTest::gtest_main)
  include(GoogleTest)
  gtest_discover_tests(etrace_tests DISCOVERY_MODE PRE_TEST)

  add_executable(etrace_interop_tests EXCLUDE_FROM_ALL test/interop/external.cpp)
  target_link_libraries(etrace_interop_tests PRIVATE etrace_agent GTest::gtest GTest::gtest_main)
  target_compile_options(etrace_interop_tests PRIVATE ${ETRACE_WARNINGS})

  add_executable(etrace_causality_tests test/causality/engine.cpp)
  target_compile_options(etrace_causality_tests PRIVATE ${ETRACE_WARNINGS})
  target_link_libraries(etrace_causality_tests PRIVATE etrace_causality)
  add_test(NAME causality_engine COMMAND etrace_causality_tests)

  add_executable(etrace_replay_tests test/replay/causality_matrix_test.cpp)
  target_compile_options(etrace_replay_tests PRIVATE ${ETRACE_WARNINGS})
  target_link_libraries(etrace_replay_tests PRIVATE etrace_app GTest::gtest GTest::gtest_main)
  add_test(NAME causality_replay_matrix COMMAND etrace_replay_tests)

  add_executable(etrace_solver_benchmark EXCLUDE_FROM_ALL benchmark/causality/solver_scale.cpp)
  target_link_libraries(etrace_solver_benchmark PRIVATE etrace_causality)
  add_executable(etrace_truth_benchmark EXCLUDE_FROM_ALL benchmark/causality/truth.cpp)
  target_link_libraries(etrace_truth_benchmark PRIVATE etrace_causality)
  add_executable(etrace_linux_pressure EXCLUDE_FROM_ALL benchmark/linux/pressure.cpp)
  target_link_libraries(etrace_linux_pressure PRIVATE etrace_agent)

  add_executable(etrace_known_delay EXCLUDE_FROM_ALL benchmark/causality/known_delay.cpp)
  target_compile_options(etrace_known_delay PRIVATE ${ETRACE_WARNINGS})
  target_link_libraries(etrace_known_delay PRIVATE etrace_query)

  # Loads BPF programs; run it privileged in the host PID namespace.
  add_executable(etrace_kernel_tests test/kernel/offcpu_kernel_test.cpp test/kernel/linux_kernel_test.cpp)
  target_compile_options(etrace_kernel_tests PRIVATE ${ETRACE_WARNINGS})
  target_link_libraries(etrace_kernel_tests PRIVATE etrace_agent GTest::gtest GTest::gtest_main -static-libstdc++ -static-libgcc)
endif()

etrace_library(etrace_recorder SOURCES src/recorder/segment.cpp src/recorder/history.cpp
  src/recorder/pin.cpp src/recorder/recovery.cpp src/recorder/revision.cpp src/recorder/followup.cpp DEPS etrace_archive_reader)
etrace_library(etrace_capture SOURCES src/capture/batch_tap.cpp src/capture/local_config.cpp src/capture/session.cpp
          src/capture/control.cpp src/capture/publication.cpp src/capture/local_plan.cpp src/capture/static_grant.cpp src/capture/authority_file.cpp
  DEPS etrace_recorder etrace_agent etrace_doctor etrace_inventory etrace_coordinator)
if(ETRACE_FULL)
  target_sources(etrace_capture PRIVATE src/capture/forward.cpp src/capture/forward_queue.cpp src/capture/remote_grant.cpp)
endif()
target_link_libraries(etrace_app PUBLIC etrace_analysis etrace_capture)

target_sources(etrace_app PRIVATE src/app/local_agent.cpp src/app/record.cpp src/app/snapshot.cpp src/app/offline.cpp
  src/toolkit/merge.cpp src/toolkit/host_arrivals.cpp src/toolkit/merge_revision.cpp src/toolkit/clock_samples.cpp src/toolkit/coverage_receipt.cpp src/report/offline_html.cpp)
if(ETRACE_BUILD_TESTS)
  enable_testing()
  add_subdirectory(test/recorder)
endif()
