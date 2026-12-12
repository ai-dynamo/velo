// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The arena's pages: one anonymous mapping, backed by transparent huge pages
//! where the kernel gives them.
//!
//! The page size matters for as long as the arena is registered. On B200,
//! registering 8 MiB takes 36.5 µs with THP and 250.9 µs with 4 KiB pages
//! (rdma-design.md). [`ArenaMemory::map`] takes these steps, in this order:
//!
//! 1. Read the THP size `H` and the THP mode. Use base pages when THP is off
//!    or the arena is smaller than `H`. On a host with 64 KiB base pages, `H`
//!    can be 512 MiB.
//! 2. Round the length up to `H`, map `length + H` bytes, and trim the
//!    mapping to an `H`-aligned range.
//! 3. `MADV_HUGEPAGE` on the range.
//! 4. Fault every page in now, with `MADV_POPULATE_WRITE` per `H` bytes, or
//!    one write per page on a kernel that refuses the advice. A later first
//!    touch got huge pages for only a small part of a large range.
//! 5. Name the range. smaps then shows it as its own entry, and it does not
//!    merge with a neighbour whose huge pages would hide a shortfall.
//! 6. Read the range's huge-page bytes from smaps. If they fall short, call
//!    `MADV_COLLAPSE` and read again. If they still fall short, warn once.
//!
//! The caller registers the range after these steps. Registration pins the
//! pages, and the kernel does not collapse pinned pages.
//!
//! The mapping is unmapped when the last [`Arc`](std::sync::Arc) to it drops.
//! The UCX worker holds one until it has deregistered the range, so the pages
//! outlive their registration.

use std::ffi::c_void;
use std::io;
use std::ptr::NonNull;
use std::sync::Once;
use std::sync::atomic::{AtomicU64, Ordering};

use nix::libc;

/// `MADV_COLLAPSE`, Linux 6.1. libc defines it for glibc targets only.
const MADV_COLLAPSE: libc::c_int = 25;

const THP_SIZE: &str = "/sys/kernel/mm/transparent_hugepage/hpage_pmd_size";
const THP_ENABLED: &str = "/sys/kernel/mm/transparent_hugepage/enabled";

/// Which pages back the arena.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PageTier {
    /// Transparent huge pages were asked for and the advice was taken.
    /// [`ArenaMemory::huge_page_bytes`] says how much they cover.
    Thp,
    /// Base pages: THP is off, or the arena is smaller than one huge page.
    Base,
}

impl PageTier {
    /// Prometheus label value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Thp => "thp",
            Self::Base => "base",
        }
    }
}

/// One anonymous mapping, unmapped on drop.
///
/// It hands out no reference to its bytes. The arena reads and writes them
/// through raw pointers, because a peer holding the arena's key can write to
/// them at any moment.
pub(crate) struct ArenaMemory {
    ptr: NonNull<u8>,
    len: usize,
    tier: PageTier,
    huge_page_bytes: u64,
    /// Unique per mapping, and part of its name in smaps.
    id: u64,
}

// SAFETY: the mapping belongs to this value alone and has no thread affinity.
// It exposes only its address, so sharing or moving it across threads cannot
// create a reference into the bytes.
unsafe impl Send for ArenaMemory {}
// SAFETY: as above.
unsafe impl Sync for ArenaMemory {}

/// The length, alignment and page size of one arena mapping, from one read
/// of the THP policy.
///
/// The budget charge, the suballocator and the mapping all take their
/// length from one layout. Each read of the policy is a separate sysfs read,
/// and the policy can change between two of them. A suballocator sized from
/// one read, over a mapping sized from another, could hand out offsets past
/// the end of the mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Layout {
    len: usize,
    align: usize,
    huge: bool,
}

impl Layout {
    /// The layout for a request of `len` bytes, on this host now.
    pub(crate) fn of(len: usize) -> Option<Self> {
        Self::with_pages(len, page_size(), huge_page_size())
    }

    /// The layout for `len` bytes, with base pages of `page` bytes and, when
    /// THP takes advice, huge pages of `huge` bytes. A request of one huge
    /// page or more is rounded up to huge pages, and any other to base pages.
    fn with_pages(len: usize, page: usize, huge: Option<usize>) -> Option<Self> {
        let huge = huge.filter(|h| len >= *h);
        let align = huge.unwrap_or(page);
        let len = len.checked_next_multiple_of(align).filter(|n| *n > 0)?;
        Some(Self {
            len,
            align,
            huge: huge.is_some(),
        })
    }

    /// Length in bytes, as mapped.
    pub(crate) fn len(&self) -> usize {
        self.len
    }
}

impl ArenaMemory {
    /// Map and populate `layout.len()` bytes.
    ///
    /// Blocking: it faults in every page, so call it off the async runtime.
    pub(crate) fn map(layout: Layout) -> io::Result<Self> {
        let page = page_size();
        let Layout { len, align, huge } = layout;
        let ptr = map_aligned(len, align)?;
        // From here every early return unmaps.
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let mut memory = Self {
            ptr,
            len,
            tier: PageTier::Base,
            huge_page_bytes: 0,
            id: NEXT.fetch_add(1, Ordering::Relaxed),
        };
        // SAFETY: the range is this mapping, and the advice changes no
        // contents. A failure leaves base pages, which still work.
        if huge && unsafe { libc::madvise(memory.base(), len, libc::MADV_HUGEPAGE) } == 0 {
            memory.tier = PageTier::Thp;
        }
        memory.populate(align, page)?;
        memory.name();
        if memory.tier == PageTier::Thp {
            memory.huge_page_bytes = memory.read_huge_page_bytes();
            if memory.huge_page_bytes < len as u64 {
                // SAFETY: as for the advice above. A failure leaves the pages
                // as they are.
                unsafe { libc::madvise(memory.base(), len, MADV_COLLAPSE) };
                memory.huge_page_bytes = memory.read_huge_page_bytes();
            }
            if memory.huge_page_bytes < len as u64 {
                static SHORT: Once = Once::new();
                SHORT.call_once(|| {
                    tracing::warn!(
                        bytes = len,
                        huge_page_bytes = memory.huge_page_bytes,
                        "rdma: huge pages cover only part of the arena; registration and \
                         transfers over the rest use base pages"
                    );
                });
            }
        }
        Ok(memory)
    }

    /// The first byte.
    pub(crate) fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// The first byte, as an address.
    pub(crate) fn addr(&self) -> usize {
        self.ptr.as_ptr() as usize
    }

    /// Length in bytes, as mapped.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Which pages were asked for.
    pub(crate) fn tier(&self) -> PageTier {
        self.tier
    }

    /// Bytes of the mapping that huge pages backed after population, from
    /// smaps. Zero for [`PageTier::Base`].
    pub(crate) fn huge_page_bytes(&self) -> u64 {
        self.huge_page_bytes
    }

    fn base(&self) -> *mut c_void {
        self.ptr.as_ptr().cast()
    }

    /// Fault in every page, `chunk` bytes per call.
    fn populate(&self, chunk: usize, page: usize) -> io::Result<()> {
        let mut offset = 0;
        while offset < self.len {
            let n = chunk.min(self.len - offset);
            // SAFETY: `offset + n <= len`, so the range lies inside this
            // mapping. The advice writes no data: it allocates zeroed pages.
            let rc = unsafe {
                libc::madvise(
                    self.base().cast::<u8>().add(offset).cast(),
                    n,
                    libc::MADV_POPULATE_WRITE,
                )
            };
            if rc != 0 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::EINVAL) {
                    return Err(err);
                }
                // A kernel before 5.14 does not know the advice.
                self.touch(offset, page);
                return Ok(());
            }
            offset += n;
        }
        Ok(())
    }

    /// Write one zero byte to each page from `offset` on.
    fn touch(&self, offset: usize, page: usize) {
        let mut at = offset;
        while at < self.len {
            // SAFETY: `at < len`, and no reference into the mapping exists.
            // The mapping is zeroed, so the write changes no byte.
            unsafe { self.ptr.as_ptr().add(at).write_volatile(0) };
            at += page;
        }
    }

    /// Give the mapping a name of its own, so smaps shows it apart from its
    /// neighbours. A kernel before 5.17 refuses, and nothing else depends on
    /// the name.
    fn name(&self) {
        // Unique per mapping: two arenas with one name could merge into one
        // smaps entry when the kernel places them side by side.
        let name = format!("velo-rdma-arena-{}\0", self.id);
        // SAFETY: the range is this mapping, and `name` is NUL-terminated and
        // outlives the call, which copies it.
        unsafe {
            libc::prctl(
                libc::PR_SET_VMA,
                libc::PR_SET_VMA_ANON_NAME as libc::c_ulong,
                self.addr() as libc::c_ulong,
                self.len as libc::c_ulong,
                name.as_ptr() as libc::c_ulong,
            )
        };
    }

    /// `AnonHugePages` of the smaps entry that starts at this mapping, or 0.
    fn read_huge_page_bytes(&self) -> u64 {
        std::fs::read_to_string("/proc/self/smaps")
            .ok()
            .and_then(|smaps| anon_huge_page_bytes(&smaps, self.addr()))
            .unwrap_or(0)
    }
}

impl Drop for ArenaMemory {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `len` are the range `map_aligned` mapped, and this
        // value owns it. Nothing reaches it after the last drop.
        unsafe { libc::munmap(self.base(), self.len) };
    }
}

impl std::fmt::Debug for ArenaMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArenaMemory")
            .field("addr", &self.addr())
            .field("len", &self.len)
            .field("tier", &self.tier)
            .field("huge_page_bytes", &self.huge_page_bytes)
            .field("id", &self.id)
            .finish()
    }
}

/// Map `len` bytes whose start is a multiple of `align`.
///
/// For an `align` above the base page, map `len + align` and unmap the head
/// and the tail around the aligned range.
fn map_aligned(len: usize, align: usize) -> io::Result<NonNull<u8>> {
    let page = page_size();
    let total = if align > page {
        len.checked_add(align)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "arena length"))?
    } else {
        len
    };
    // SAFETY: a fresh private anonymous mapping. It aliases nothing.
    let base = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            total,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
            -1,
            0,
        )
    };
    if base == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    let base = base as usize;
    let start = base.next_multiple_of(align);
    let head = start - base;
    let tail = total - head - len;
    // SAFETY: both ranges lie inside the mapping made above, outside the
    // aligned range this returns, and are page-aligned because `base`,
    // `start` and `len` are.
    unsafe {
        if head != 0 {
            libc::munmap(base as *mut c_void, head);
        }
        if tail != 0 {
            libc::munmap((start + len) as *mut c_void, tail);
        }
    }
    NonNull::new(start as *mut u8).ok_or_else(|| io::Error::other("mmap returned null"))
}

/// The base page size.
fn page_size() -> usize {
    // SAFETY: `sysconf` reads a constant.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    usize::try_from(size)
        .ok()
        .filter(|s| *s > 0)
        .unwrap_or(4096)
}

/// The THP size, when THP is on in `always` or `madvise` mode.
pub(super) fn huge_page_size() -> Option<usize> {
    let enabled = std::fs::read_to_string(THP_ENABLED).ok()?;
    if !thp_mode_allows_madvise(&enabled) {
        return None;
    }
    std::fs::read_to_string(THP_SIZE)
        .ok()?
        .trim()
        .parse::<usize>()
        .ok()
        .filter(|h| h.is_power_of_two() && *h > page_size())
}

/// Whether the THP mode, as `enabled` prints it, takes `MADV_HUGEPAGE`.
fn thp_mode_allows_madvise(enabled: &str) -> bool {
    enabled.contains("[always]") || enabled.contains("[madvise]")
}

/// `AnonHugePages` in bytes, from the smaps entry that starts at `start`.
fn anon_huge_page_bytes(smaps: &str, start: usize) -> Option<u64> {
    let header = format!("{start:x}-");
    let mut inside = false;
    for line in smaps.lines() {
        let first = line.split_whitespace().next().unwrap_or("");
        if !first.ends_with(':') && first.contains('-') {
            inside = line.starts_with(&header);
            continue;
        }
        if inside && let Some(value) = line.strip_prefix("AnonHugePages:") {
            let kib: u64 = value.trim().trim_end_matches("kB").trim().parse().ok()?;
            return kib.checked_mul(1024);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The THP mode as `enabled` prints it, or `None` without THP.
    fn thp_mode() -> Option<String> {
        std::fs::read_to_string(THP_ENABLED).ok()
    }

    /// An arena at least one huge page long starts on a huge-page boundary
    /// and asks for huge pages, so registering and reading it walks fewer
    /// pages. Below one huge page it uses base pages.
    ///
    /// Skipped when THP is off: then every arena uses base pages.
    #[test]
    fn an_arena_of_a_huge_page_or_more_is_aligned_and_asks_for_huge_pages() {
        let Some(mode) = thp_mode().filter(|m| thp_mode_allows_madvise(m)) else {
            eprintln!("skipped: THP is off");
            return;
        };
        let h = huge_page_size().expect("THP is on, so its size is readable");

        for len in [h, 4 * h, 3 * h + 1] {
            let memory = ArenaMemory::map(Layout::of(len).expect("layout")).expect("map");
            assert_eq!(memory.addr() % h, 0, "{len} B: not on a {h} B boundary");
            assert_eq!(memory.len(), len.next_multiple_of(h));
            assert_eq!(memory.tier(), PageTier::Thp, "{len} B in mode {mode:?}");
            assert!(
                memory.huge_page_bytes() <= memory.len() as u64,
                "smaps reports more huge pages than the mapping holds"
            );
        }

        let small = ArenaMemory::map(Layout::of(h / 2).expect("layout")).expect("map");
        assert_eq!(small.tier(), PageTier::Base);
        assert_eq!(small.huge_page_bytes(), 0);
        assert_eq!(small.len(), h / 2);
    }

    /// A mapping takes its length and alignment from its layout, whatever
    /// the THP policy says when it maps. The budget and the suballocator are
    /// sized from the same layout, so a policy change during build cannot
    /// leave the suballocator larger than the mapping.
    #[test]
    fn a_mapping_has_the_length_of_its_layout() {
        let page = page_size();
        let huge = 2 << 20;
        assert!(huge > page, "a huge page is larger than a base page");
        let request = huge + page;
        for (thp, len) in [(Some(huge), 2 * huge), (None, huge + page)] {
            let layout = Layout::with_pages(request, page, thp).expect("layout");
            assert_eq!(layout.len(), len, "THP {thp:?}");
            let memory = ArenaMemory::map(layout).expect("map");
            assert_eq!(memory.len(), len, "THP {thp:?}");
            assert_eq!(memory.addr() % layout.align, 0, "THP {thp:?}");
        }
    }

    /// Every byte of a fresh arena reads zero and keeps what is written to
    /// it, on both tiers, and the mapping is gone after the drop.
    #[test]
    fn an_arena_is_zeroed_writable_and_unmapped_on_drop() {
        let page = page_size();
        let lens = match huge_page_size() {
            Some(h) => vec![page, 2 * h],
            None => vec![page, 64 * page],
        };
        for len in lens {
            let memory = ArenaMemory::map(Layout::of(len).expect("layout")).expect("map");
            let ptr = memory.as_ptr();
            // SAFETY: the mapping is `memory.len()` bytes long, and no other
            // reference into it exists.
            let bytes = unsafe { std::slice::from_raw_parts_mut(ptr, memory.len()) };
            assert!(bytes.iter().all(|b| *b == 0), "{len} B: not zeroed");
            bytes.fill(0xa5);
            assert!(bytes.iter().all(|b| *b == 0xa5));
            let name = format!("[anon:velo-rdma-arena-{}]", memory.id);
            let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
            let named = smaps.contains(&name);
            drop(memory);
            let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
            // A kernel before 5.17 names nothing, and then only the map and
            // the writes above are checked.
            if named {
                assert!(
                    !smaps.contains(&name),
                    "{len} B: the arena is still mapped after its drop"
                );
            }
        }
    }

    /// The smaps reader takes the value from the named entry only, and
    /// reports `None` for an address with no entry.
    #[test]
    fn huge_page_bytes_come_from_the_entry_at_the_address() {
        let smaps = "\
7f0000000000-7f0000200000 rw-p 00000000 00:00 0 [anon:other]
Size:               2048 kB
AnonHugePages:      2048 kB
VmFlags: rd wr mr mw me ac
7f0000400000-7f0000800000 rw-p 00000000 00:00 0 [anon:velo-rdma-arena-1]
Size:               4096 kB
AnonHugePages:      2048 kB
VmFlags: rd wr mr mw me ac hg
";
        assert_eq!(
            anon_huge_page_bytes(smaps, 0x7f00_0040_0000),
            Some(2048 * 1024)
        );
        assert_eq!(anon_huge_page_bytes(smaps, 0x7f00_0100_0000), None);
    }
}
