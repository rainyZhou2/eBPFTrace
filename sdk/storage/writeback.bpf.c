// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
#include <linux/bpf.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_tracing.h>
#include "writeback_abi.h"

#pragma clang attribute push(__attribute__((preserve_access_index)), apply_to = record)
struct super_block { __u32 s_dev; };
struct inode { struct super_block *i_sb; unsigned long i_ino; };
struct address_space { struct inode *host; };
struct folio { struct address_space *mapping; unsigned long index; };
struct page;
struct bio_vec { struct page *bv_page; unsigned int bv_len, bv_offset; };
struct block_device { __u32 bd_dev; };
struct bvec_iter { unsigned int bi_size, bi_idx, bi_bvec_done; };
struct bio {
	struct block_device *bi_bdev;
	struct bvec_iter bi_iter;
	struct bio_vec *bi_io_vec;
	unsigned short bi_vcnt;
	unsigned char bi_status;
	unsigned int bi_opf;
};
#pragma clang attribute pop

#define TABLE(name, value_type, limit) \
	struct { \
		__uint(type, BPF_MAP_TYPE_HASH); \
		__uint(max_entries, limit); \
		__type(key, __u64); \
		__type(value, value_type); \
	} name SEC(".maps")
TABLE(writers, struct etrace_write, 1);
TABLE(dirty_pages, struct etrace_dirty, 4096);
TABLE(submitted, struct etrace_bio, 1024);

struct {
	__uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, struct etrace_bio);
} staging SEC(".maps");
struct {
	__uint(type, BPF_MAP_TYPE_RINGBUF);
	__uint(max_entries, 1 << 20);
} completed SEC(".maps");
struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, __u32);
} losses SEC(".maps");

static __always_inline int lost(void)
{
	__u32 key = 0;
	__u32 *flag = bpf_map_lookup_elem(&losses, &key);
	if (flag)
		*flag = 1;
	return 0;
}

SEC("fexit/filemap_dirty_folio")
int BPF_PROG(track_dirty, struct address_space *mapping, struct folio *folio, _Bool changed)
{
	__u64 thread = bpf_get_current_pid_tgid(), id = (__u64)folio;
	struct etrace_write *active = bpf_map_lookup_elem(&writers, &thread);
	if (bpf_map_lookup_elem(&dirty_pages, &id))
		return lost();
	if (!active || !changed)
		return 0;
	struct inode *inode = BPF_CORE_READ(mapping, host);
	if (active->inode != BPF_CORE_READ(inode, i_ino) ||
	    active->device != BPF_CORE_READ(inode, i_sb, s_dev))
		return 0;
	struct etrace_dirty page = {.file = *active, .index = BPF_CORE_READ(folio, index),
				    .dirty_ns = bpf_ktime_get_ns()};
	return bpf_map_update_elem(&dirty_pages, &id, &page, BPF_NOEXIST) ? lost() : 0;
}

SEC("fentry/__folio_start_writeback")
int BPF_PROG(track_writeback, struct folio *folio)
{
	__u64 id = (__u64)folio;
	struct etrace_dirty *page = bpf_map_lookup_elem(&dirty_pages, &id);
	if (!page)
		return 0;
	struct inode *inode = BPF_CORE_READ(folio, mapping, host);
	if (page->writeback_ns || page->index != BPF_CORE_READ(folio, index) ||
	    page->file.inode != BPF_CORE_READ(inode, i_ino) ||
	    page->file.device != BPF_CORE_READ(inode, i_sb, s_dev))
		return lost();
	page->writeback_ns = bpf_ktime_get_ns();
	return 0;
}

SEC("tp_btf/block_bio_queue")
int BPF_PROG(track_submit, struct bio *bio)
{
	__u32 count = BPF_CORE_READ(bio, bi_vcnt);
	if (!count || count > etrace_max_vectors || (BPF_CORE_READ(bio, bi_opf) & 0xff) != 1)
		return 0;
	struct bio_vec *vectors = BPF_CORE_READ(bio, bi_io_vec);
	__u64 first = (__u64)BPF_CORE_READ(vectors, bv_page);
	struct etrace_dirty *head = bpf_map_lookup_elem(&dirty_pages, &first);
	if (!head)
		return 0;
	__u32 zero = 0, size = head->file.page_size;
	struct etrace_bio *event = bpf_map_lookup_elem(&staging, &zero);
	if (!event || head->file.device != BPF_CORE_READ(bio, bi_bdev, bd_dev) ||
	    BPF_CORE_READ(bio, bi_iter.bi_size) != size * count ||
	    BPF_CORE_READ(bio, bi_iter.bi_idx) || BPF_CORE_READ(bio, bi_iter.bi_bvec_done))
		return lost();
	event->submit_ns = bpf_ktime_get_ns();
	event->count = count;
	for (int i = 0; i < etrace_max_vectors; ++i) {
		if (i >= count)
			break;
		struct bio_vec *vector = &vectors[i];
		__u64 ref = (__u64)BPF_CORE_READ(vector, bv_page);
		struct etrace_dirty *page = bpf_map_lookup_elem(&dirty_pages, &ref);
		if (!page || !page->writeback_ns || BPF_CORE_READ(vector, bv_offset) ||
		    BPF_CORE_READ(vector, bv_len) != size || page->file.inode != head->file.inode ||
		    page->file.device != head->file.device || page->index != head->index + i)
			return lost();
		event->pages[i] = *page;
	}
	__u64 key = (__u64)bio;
	return bpf_map_update_elem(&submitted, &key, event, BPF_NOEXIST) ? lost() : 0;
}

SEC("tp_btf/block_bio_complete")
int BPF_PROG(track_completion, void *queue, struct bio *bio)
{
	__u64 key = (__u64)bio;
	struct etrace_bio *event = bpf_map_lookup_elem(&submitted, &key);
	if (!event)
		return 0;
	event->complete_ns = bpf_ktime_get_ns();
	__u8 status = 0;
	__u32 remaining = 0;
	const int invalid = BPF_CORE_READ_INTO(&status, bio, bi_status) ||
			    BPF_CORE_READ_INTO(&remaining, bio, bi_iter.bi_size);
	event->error = status;
	if (invalid || (!status && remaining) ||
	    bpf_ringbuf_output(&completed, event, sizeof(*event), 0))
		lost();
	bpf_map_delete_elem(&submitted, &key);
	return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
