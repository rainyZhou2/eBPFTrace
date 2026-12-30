if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_executable(etrace_recorder_crash crash.cpp)
  target_link_libraries(etrace_recorder_crash PRIVATE etrace_recorder)
  target_compile_options(etrace_recorder_crash PRIVATE ${ETRACE_WARNINGS})
  target_link_options(etrace_recorder_crash PRIVATE
    -Wl,--wrap=fsync -Wl,--wrap=renameat -Wl,--wrap=renameat2)
  add_test(NAME recorder_crash COMMAND etrace_recorder_crash)
  set_tests_properties(recorder_crash PROPERTIES TIMEOUT 60)
endif()
