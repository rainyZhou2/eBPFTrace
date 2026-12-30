#pragma once

#include <google/protobuf/message.h>

#include "recorder/archive.h"

namespace etrace::recorder::validation {
void check(bool condition, const char* message);
void limit(bool condition, const char* message);
void parse(google::protobuf::Message& into, std::string_view bytes, const ReaderLimits& limits = {});
void metadata(const pb::CaptureMetadata&);
void frame(const pb::FrameEntry&, uint64_t length, const ReaderLimits&);
void payload(const pb::FrameEntry&, std::string_view bytes, const pb::CaptureMetadata&, const ReaderLimits&,
             const pb::ArchiveIndex* = nullptr, pb::FrameEntry* timing = nullptr);
}  // namespace etrace::recorder::validation
