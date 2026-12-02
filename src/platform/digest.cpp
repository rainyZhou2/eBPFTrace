#include "platform/digest.h"

#include <openssl/sha.h>

#include <array>

#include "platform/hex.h"

namespace etrace {

std::string sha256_hex(std::string_view data) {
	std::array<uint8_t, SHA256_DIGEST_LENGTH> digest{};
	SHA256(reinterpret_cast<const unsigned char*>(data.data()), data.size(), digest.data());
	return hex_encode(digest);
}

}  // namespace etrace
