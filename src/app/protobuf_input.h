#pragma once
#include <google/protobuf/json/json.h>
#include <array>
#include <fstream>
#include <iostream>
#include "platform/error.h"

namespace etrace::app::causality_cli {
template <class Message>
Message read_input(const std::string& path, size_t limit, bool json = false) {
	std::ifstream file;
	if (path != "-") {
		file.open(path, std::ios::binary);
		if (!file) {
			throw Error("cannot open protobuf input");
		}
	}
	auto& input = path == "-" ? std::cin : file;
	std::string bytes;
	std::array<char, 8192> chunk{};
	while (input.read(chunk.data(), chunk.size()) || input.gcount()) {
		auto n = static_cast<size_t>(input.gcount());
		if (n > limit - bytes.size()) {
			throw Error("protobuf input exceeds the byte limit");
		}
		bytes.append(chunk.data(), n);
	}
	Message message;
	if (!input.eof())
		throw Error("failed reading input");
	if (json) {
		if (!google::protobuf::json::JsonStringToMessage(bytes, &message).ok() ||
		    message.ByteSizeLong() > limit)
			throw Error("cannot decode JSON input");
	} else if (!message.ParseFromString(bytes)) {
		throw Error("cannot decode protobuf input");
	}
	return message;
}

}  // namespace etrace::app::causality_cli
