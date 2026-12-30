#pragma once

#include "toolkit/merge.h"

namespace etrace::toolkit {
class CoverageReceipt;
recorder::pb::OfflinePages bind_revision(const PreviousMerge&, const causality::SolveBudget&,
                                         const recorder::pb::RunInventory&, const CoverageReceipt*,
                                         recorder::pb::MergeProvenance&, recorder::pb::CaptureMetadata&);
}  // namespace etrace::toolkit
