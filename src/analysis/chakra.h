#pragma once

#include <string>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {

// Exports a solved diagnosis DAG into an MLCommons Chakra Execution Trace
// (ET) JSON document suitable for downstream critical-path and network/topology
// simulators (such as ASTRA-sim / HTA). Only SEMANTIC dependency edges become
// ctrl_deps so unverified associations never corrupt replay topology.
std::string export_chakra_et_json(const v1::Diagnosis& diagnosis);

}  // namespace etrace::causality
