#include <elf.h>
#include <gtest/gtest.h>

#include <array>
#include <cstddef>

#include "symbol/elf.h"
#include "testutil.h"

namespace etrace {
namespace {

struct VersionedLibrary {
	Elf64_Ehdr header{};
	Elf64_Phdr text{};
	std::array<Elf64_Shdr, 4> sections{};
	char strings[6] = "\0wait";
	std::array<Elf64_Sym, 3> symbols{};
	std::array<Elf64_Half, 3> versions{0, 0x8002, 3};

	VersionedLibrary() {
		std::memcpy(header.e_ident, ELFMAG, SELFMAG);
		header.e_ident[EI_CLASS] = ELFCLASS64;
		header.e_ident[EI_DATA] = ELFDATA2LSB;
		header.e_phoff = offsetof(VersionedLibrary, text);
		header.e_phnum = 1;
		header.e_phentsize = sizeof(Elf64_Phdr);
		header.e_shoff = offsetof(VersionedLibrary, sections);
		header.e_shnum = sections.size();
		header.e_shentsize = sizeof(Elf64_Shdr);
		text = {.p_type = PT_LOAD, .p_flags = PF_X, .p_offset = 32, .p_vaddr = 4096, .p_filesz = 100};
		sections[1] = {.sh_type = SHT_STRTAB,
		               .sh_offset = offsetof(VersionedLibrary, strings),
		               .sh_size = sizeof(strings)};
		sections[2] = {.sh_type = SHT_DYNSYM,
		               .sh_offset = offsetof(VersionedLibrary, symbols),
		               .sh_size = sizeof(symbols),
		               .sh_link = 1,
		               .sh_entsize = sizeof(Elf64_Sym)};
		sections[3] = {.sh_type = SHT_GNU_versym,
		               .sh_offset = offsetof(VersionedLibrary, versions),
		               .sh_size = sizeof(versions),
		               .sh_link = 2,
		               .sh_entsize = sizeof(Elf64_Half)};
		symbols[1] = {
		        .st_name = 1, .st_info = ELF64_ST_INFO(STB_GLOBAL, STT_FUNC), .st_shndx = 1, .st_value = 4100};
		symbols[2] = symbols[1];
		symbols[2].st_value = 4120;
	}

	std::optional<uint64_t> resolve(std::string_view name = "wait") const {
		testing::TempDir dir;
		testing::write_file(dir / "lib.so", std::string(reinterpret_cast<const char*>(this), sizeof(*this)));
		return symbol::ElfFile::open(dir / "lib.so")->function_offset(name);
	}
};

TEST(PthreadSymbol, SelectsDefaultVersionAndTranslatesExecutableAddress) {
	VersionedLibrary lib;
	EXPECT_EQ(lib.resolve(), 56u);
	EXPECT_FALSE(lib.resolve("missing"));
	std::swap(lib.versions[1], lib.versions[2]);
	EXPECT_EQ(lib.resolve(), 36u);
	lib.versions[1] |= 0x8000;
	EXPECT_FALSE(lib.resolve());
}

TEST(PthreadSymbol, HandlesUnversionedAliasesWeakSymbolsAndAmbiguity) {
	VersionedLibrary lib;
	lib.sections[3] = {};
	EXPECT_FALSE(lib.resolve());
	lib.symbols[2].st_info = ELF64_ST_INFO(STB_WEAK, STT_FUNC);
	EXPECT_EQ(lib.resolve(), 36u);
	lib.symbols[1].st_shndx = SHN_UNDEF;
	EXPECT_EQ(lib.resolve(), 56u);
	lib.symbols[1] = lib.symbols[2];
	EXPECT_EQ(lib.resolve(), 56u);
}

TEST(PthreadSymbol, RejectsTruncatedVersionsAndNonExecutableOffsets) {
	VersionedLibrary lib;
	--lib.sections[3].sh_size;
	EXPECT_FALSE(lib.resolve());
	++lib.sections[3].sh_size;
	lib.text.p_flags = PF_R;
	EXPECT_FALSE(lib.resolve());
	lib.text.p_flags = PF_X;
	lib.symbols[2].st_value = lib.text.p_vaddr + lib.text.p_filesz;
	EXPECT_FALSE(lib.resolve());
}
}  // namespace
}  // namespace etrace
