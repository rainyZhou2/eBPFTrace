etrace_library(etrace_archive_io SOURCES src/recorder/io.cpp DEPS etrace_digest etrace_archive_proto)
target_sources(etrace_replay PRIVATE src/toolkit/window_builder.cpp src/toolkit/window_budget.cpp)
etrace_library(etrace_inventory SOURCES src/toolkit/run_inventory.cpp src/toolkit/inventory_document.cpp
  DEPS etrace_archive_io etrace_replay nlohmann_json::nlohmann_json)
etrace_library(etrace_archive_reader SOURCES src/recorder/archive.cpp src/recorder/validate.cpp
  DEPS etrace_archive_io etrace_ingest_proto)
etrace_library(etrace_analysis SOURCES src/toolkit/analyze.cpp src/toolkit/page_sort.cpp src/toolkit/paged_facts.cpp src/toolkit/compare.cpp src/toolkit/semantic_compare.cpp src/report/result.cpp src/report/profile.cpp
  src/report/attribution.cpp src/report/explanations.cpp src/recorder/redact.cpp src/recorder/regression.cpp src/recorder/reduction.cpp
  src/toolkit/device_policy.cpp
  DEPS etrace_replay etrace_archive_reader etrace_wire etrace_inventory nlohmann_json::nlohmann_json)
add_subdirectory(sdk/analyze)

if(ETRACE_BUILD_TESTS)
  if(NOT ETRACE_FULL)
    enable_testing()
    find_package(GTest CONFIG REQUIRED)
    add_executable(etrace_analysis_tests test/unit/toolkit_test.cpp test/unit/archive_test.cpp test/unit/common_coverage_test.cpp
      test/unit/requirements_ledger_test.cpp test/unit/semantic_compare_test.cpp test/unit/attribution_path_test.cpp
      test/unit/explanation_and_measurement_test.cpp test/unit/joint_intervention_test.cpp
      test/unit/collective_reduction_test.cpp test/unit/regression_archive_test.cpp test/unit/probe_shadow_test.cpp
      test/unit/holdout_validation_test.cpp test/unit/paged_facts_test.cpp)
    target_compile_definitions(etrace_analysis_tests PRIVATE ETRACE_SOURCE_DIR="${CMAKE_SOURCE_DIR}")
    target_link_libraries(etrace_analysis_tests PRIVATE etrace_analysis GTest::gtest_main)
    add_test(NAME analysis COMMAND etrace_analysis_tests)
  endif()
  add_executable(etrace_fixture EXCLUDE_FROM_ALL test/toolkit/fixture.cpp)
  target_link_libraries(etrace_fixture PRIVATE etrace_analysis)
  add_executable(etrace_merge_fixture EXCLUDE_FROM_ALL test/merge/fixture.cpp)
  target_link_libraries(etrace_merge_fixture PRIVATE etrace_analysis etrace_inventory)
  if(NOT ETRACE_BUILD_PROFILE STREQUAL "analysis")
    target_sources(etrace_merge_fixture PRIVATE test/merge/recorded.cpp)
    target_compile_definitions(etrace_merge_fixture PRIVATE ETRACE_TEST_RECORD_LEDGER=1)
    target_link_libraries(etrace_merge_fixture PRIVATE etrace_capture)
  endif()
endif()
