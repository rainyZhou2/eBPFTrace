#include "unwind/sframe.h"

#include <cstring>

namespace etrace::unwind {
namespace {

constexpr uint8_t kAbiAmd64Little = 3;
constexpr uint8_t kAbiAarch64Little = 2;
constexpr uint8_t kFreTypeAddr1 = 0;
constexpr uint8_t kFreTypeAddr2 = 1;
constexpr uint8_t kFreTypeAddr4 = 2;

template <class T>
bool read_le(std::string_view data, size_t& pos, T& out) {
	if (pos + sizeof(T) > data.size()) {
		return false;
	}
	std::memcpy(&out, data.data() + pos, sizeof(T));
	pos += sizeof(T);
	return true;
}

bool read_signed(std::string_view data, size_t& pos, uint8_t size_code, int32_t& out) {
	if (size_code == 0) {
		int8_t v = 0;
		if (!read_le(data, pos, v))
			return false;
		out = v;
		return true;
	}
	if (size_code == 1) {
		int16_t v = 0;
		if (!read_le(data, pos, v))
			return false;
		out = v;
		return true;
	}
	if (size_code == 2) {
		int32_t v = 0;
		if (!read_le(data, pos, v))
			return false;
		out = v;
		return true;
	}
	return false;
}

bool read_unsigned_addr(std::string_view data, size_t& pos, uint8_t fre_type, uint32_t& out) {
	if (fre_type == kFreTypeAddr1) {
		uint8_t v = 0;
		if (!read_le(data, pos, v))
			return false;
		out = v;
		return true;
	}
	if (fre_type == kFreTypeAddr2) {
		uint16_t v = 0;
		if (!read_le(data, pos, v))
			return false;
		out = v;
		return true;
	}
	if (fre_type == kFreTypeAddr4) {
		return read_le(data, pos, out);
	}
	return false;
}

struct SFrameHeader {
	uint16_t magic;
	uint8_t version;
	uint8_t flags;
	uint8_t abi_arch;
	int8_t cfa_fixed_fp_offset;
	int8_t cfa_fixed_ra_offset;
	uint8_t auxhdr_len;
	uint32_t num_fdes;
	uint32_t num_fres;
	uint32_t fre_len;
	uint32_t fdeoff;
	uint32_t freoff;
};
static_assert(sizeof(SFrameHeader) == 28);

struct SFrameFde {
	int32_t func_start_address;
	uint32_t func_size;
	uint32_t func_start_fre_off;
	uint32_t func_num_fres;
	uint8_t func_info;
	uint8_t func_rep_size;
	uint16_t func_padding2;
};
static_assert(sizeof(SFrameFde) == 20);

}  // namespace

std::vector<Row> parse_sframe(std::string_view data, uint64_t section_vaddr, Arch arch) {
	if (data.size() < sizeof(SFrameHeader)) {
		return {};
	}
	SFrameHeader hdr{};
	std::memcpy(&hdr, data.data(), sizeof(hdr));
	if (hdr.magic != kSFrameMagic || hdr.version != kSFrameVersion2) {
		return {};
	}
	const uint8_t want_abi = arch == Arch::x86_64 ? kAbiAmd64Little : kAbiAarch64Little;
	if (hdr.abi_arch != want_abi) {
		return {};
	}
	const size_t body_start = sizeof(SFrameHeader) + hdr.auxhdr_len;
	const size_t fde_base = body_start + hdr.fdeoff;
	const size_t fre_base = body_start + hdr.freoff;
	if (fde_base > data.size() || fre_base > data.size() ||
	    static_cast<uint64_t>(hdr.num_fdes) * sizeof(SFrameFde) > data.size() - fde_base) {
		return {};
	}

	std::vector<Row> rows;
	rows.reserve(static_cast<size_t>(hdr.num_fres) + hdr.num_fdes);
	for (uint32_t i = 0; i < hdr.num_fdes; ++i) {
		SFrameFde fde{};
		std::memcpy(&fde, data.data() + fde_base + static_cast<size_t>(i) * sizeof(SFrameFde), sizeof(fde));
		const uint64_t func_pc = static_cast<uint64_t>(static_cast<int64_t>(section_vaddr) +
		                                               static_cast<int64_t>(fde.func_start_address));
		const uint8_t fre_type = fde.func_info & 0x0f;
		size_t pos = fre_base + fde.func_start_fre_off;
		for (uint32_t j = 0; j < fde.func_num_fres; ++j) {
			uint32_t offset = 0;
			uint8_t info = 0;
			if (!read_unsigned_addr(data, pos, fre_type, offset) || !read_le(data, pos, info)) {
				break;
			}
			const uint8_t base_reg = info & 0x01;
			const uint8_t num_offsets = (info >> 1) & 0x0f;
			const uint8_t off_size = (info >> 5) & 0x03;
			if (num_offsets < 1 || num_offsets > 3) {
				break;
			}
			int32_t offsets[3] = {0, 0, 0};
			bool ok = true;
			for (uint8_t k = 0; k < num_offsets; ++k) {
				if (!read_signed(data, pos, off_size, offsets[k])) {
					ok = false;
					break;
				}
			}
			if (!ok) {
				break;
			}
			Row row;
			row.pc = func_pc + offset;
			row.cfa = base_reg == 0 ? CFAKind::fp : CFAKind::sp;
			row.cfa_offset = offsets[0];
			if (arch == Arch::x86_64) {
				// On x86-64, RA is fixed at CFA + cfa_fixed_ra_offset (typically -8).
				row.ra = {RuleKind::offset, hdr.cfa_fixed_ra_offset};
				if (num_offsets >= 2) {
					row.fp = {RuleKind::offset, offsets[1]};
				} else {
					row.fp = {RuleKind::same, 0};
				}
			} else {
				// On arm64, offsets[1] is RA (if present), offsets[2] is FP (if present).
				if (num_offsets >= 2) {
					row.ra = {RuleKind::offset, offsets[1]};
				} else {
					row.ra = {RuleKind::same, 0};
				}
				if (num_offsets >= 3) {
					row.fp = {RuleKind::offset, offsets[2]};
				} else {
					row.fp = {RuleKind::same, 0};
				}
			}
			rows.push_back(row);
		}
		if (fde.func_size > 0) {
			Row end;
			end.pc = func_pc + fde.func_size;
			end.cfa = CFAKind::none;
			rows.push_back(end);
		}
	}
	return normalize(std::move(rows));
}

}  // namespace etrace::unwind
