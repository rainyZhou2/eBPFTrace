#include <etrace_analyze.hpp>
#include <fstream>
#include <iostream>
#include <iterator>
int main(int argc, char** argv) {
	if (argc != 2 && argc != 3)
		return 2;
	std::ifstream file(argv[1], std::ios::binary);
	if (!file)
		return 1;
	std::string input(std::istreambuf_iterator<char>{file}, {});
	etrace::analyze::Analyzer analyzer;
	auto request = analyzer.request(
	        argc == 3 ? argv[2] : R"({"schema":"etrace.analyze/v1","mode":"exact","input_kind":"archive"})");
	std::cout << request.bytes(input);
}
