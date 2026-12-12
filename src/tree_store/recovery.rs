use crate::db::{RepairSession, TableHandle};
use crate::transaction_tracker::SavepointId;
#[cfg(debug_assertions)]
use crate::transactions::DATA_ALLOCATED_TABLE;
use crate::transactions::{
    DATA_FREED_TABLE, PageList, SAVEPOINT_TABLE, SYSTEM_FREED_TABLE, TransactionIdWithPagination,
};
use crate::tree_store::btree_base::{
    BRANCH, Checksum, LEAF, MAX_BTREE_DEPTH, branch_children_from_bytes, verify_branch_checksum,
    verify_leaf_checksum,
};
#[cfg(debug_assertions)]
use crate::tree_store::page_store::PageNumberHashSet;
use crate::tree_store::page_store::{
    Allocators, DatabaseLayout, FastHashMapU64, MAX_MAX_PAGE_ORDER, PageNumber, ScanGeometry,
    SerializedSavepoint, TransactionalMemory,
};
use crate::tree_store::{
    BtreeHeader, DynamicCollection, InternalTableDefinition, LeafAccessor, TableType,
};
use crate::types::Value;
use crate::{DatabaseError, Result, StorageError};
use alloc::format;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::ops::Range;
#[cfg(all(feature = "std", not(target_family = "wasm")))]
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

// Maximum number of tasks sorted and dispatched per wave (~8 MiB metadata = up to 1 GiB of 4 KiB pages).
const MAX_BATCH_TASKS: usize = 262_144;
// Caps branch-level batch size so expanding one wave does not blow up the child level beyond MAX_BATCH_TASKS.
const MAX_BRANCH_EXPAND_BATCH: usize = 2_048;
// Sub-wave byte cap so `repair_callback` fires smoothly and `abort()` stops promptly on large databases.
const CALLBACK_SUBWAVE_BYTES: u64 = 32 * 1024 * 1024;
// Bridge small free-page gaps (up to 32 KiB = 8 default 4 KiB pages) to avoid extra read syscalls.
const MAX_COALESCE_GAP: u64 = 32 * 1024;
// Cap coalesced read chunks at 512 KiB to saturate sequential I/O while bounding per-worker scratch RAM.
const MAX_CHUNK_BYTES: usize = 512 * 1024;
// Avoid spawning OS threads on small databases where single-threaded execution is faster.
#[cfg(all(feature = "std", not(target_family = "wasm")))]
const PARALLEL_THRESHOLD_BYTES: u64 = 1024 * 1024;
#[cfg(all(feature = "std", not(target_family = "wasm")))]
const PARALLEL_MIN_CHUNKS: usize = 4;
#[cfg(all(feature = "std", not(target_family = "wasm")))]
const MAX_RECOVERY_THREADS: usize = 8;
// Caps verified entries cached and staged for savepoint Merkle deduplication (~64 MiB combined).
const MAX_VERIFIED_LEAF_CACHE: usize = 1_000_000;
const MAX_VERIFIED_BRANCH_CACHE: usize = 1_000_000;

const DYNAMIC_COLLECTION_SUBTREE_V2: u8 = 3;

#[inline]
fn pack_page(page: PageNumber) -> u64 {
    u64::from_le_bytes(page.to_le_bytes())
}

#[inline]
fn unpack_page(packed: u64) -> PageNumber {
    PageNumber::from_le_bytes(packed.to_le_bytes())
}

#[inline]
fn pack_checksum(checksum: Checksum) -> [u64; 2] {
    let bytes = checksum.to_le_bytes();
    [
        u64::from_le_bytes(bytes[..8].try_into().unwrap()),
        u64::from_le_bytes(bytes[8..].try_into().unwrap()),
    ]
}

#[inline]
fn unpack_checksum(words: [u64; 2]) -> Checksum {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&words[0].to_le_bytes());
    bytes[8..].copy_from_slice(&words[1].to_le_bytes());
    Checksum::from_le_bytes(bytes)
}

// Compact 32-byte task descriptor (8-byte aligned; avoids 16-byte u128 padding).
#[derive(Copy, Clone)]
struct ScanTask {
    packed_page: u64,
    expected_checksum: [u64; 2],
    role_id: u32,
    depth: u8,
}

impl ScanTask {
    #[inline]
    fn new(page: PageNumber, checksum: Checksum, role_id: u32, depth: u8) -> Self {
        Self {
            packed_page: pack_page(page),
            expected_checksum: pack_checksum(checksum),
            role_id,
            depth,
        }
    }

    #[inline]
    fn page(&self) -> PageNumber {
        unpack_page(self.packed_page)
    }

    #[inline]
    fn checksum(&self) -> Checksum {
        unpack_checksum(self.expected_checksum)
    }

    // Monotonic physical-offset sort key. Safe because every enqueued page has already passed
    // `validate_and_address` (`page_order <= MAX_MAX_PAGE_ORDER`), avoiding `PageNumber::Ord`.
    #[inline]
    fn physical_sort_key(&self) -> (u32, u64) {
        let p = self.page();
        (p.region, u64::from(p.page_index) << p.page_order)
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
enum TreeKind {
    DataMaster,
    SystemMaster,
    SavepointMaster,
    Normal {
        fixed_key_size: Option<usize>,
        fixed_value_size: Option<usize>,
    },
    MultimapOuter {
        fixed_key_size: Option<usize>,
        fixed_value_size: Option<usize>,
    },
    SystemSavepoint,
    SystemFreed,
    #[cfg(debug_assertions)]
    SystemDebugAllocated,
}

impl TreeKind {
    fn key_value_widths(self) -> (Option<usize>, Option<usize>) {
        match self {
            TreeKind::DataMaster | TreeKind::SystemMaster | TreeKind::SavepointMaster => {
                (None, None)
            }
            TreeKind::Normal {
                fixed_key_size,
                fixed_value_size,
            } => (fixed_key_size, fixed_value_size),
            TreeKind::MultimapOuter {
                fixed_key_size,
                fixed_value_size,
            } => (
                fixed_key_size,
                DynamicCollection::<()>::fixed_width_with(fixed_value_size),
            ),
            TreeKind::SystemSavepoint => (
                SavepointId::fixed_width(),
                SerializedSavepoint::fixed_width(),
            ),
            TreeKind::SystemFreed => (
                TransactionIdWithPagination::fixed_width(),
                PageList::fixed_width(),
            ),
            #[cfg(debug_assertions)]
            TreeKind::SystemDebugAllocated => (
                TransactionIdWithPagination::fixed_width(),
                PageList::fixed_width(),
            ),
        }
    }

    fn verify_role(self) -> Option<VerifyRole> {
        match self {
            TreeKind::DataMaster | TreeKind::SavepointMaster => Some(VerifyRole::MasterTableTree),
            TreeKind::Normal {
                fixed_key_size,
                fixed_value_size,
            } => Some(VerifyRole::Normal {
                fixed_key_size,
                fixed_value_size,
            }),
            TreeKind::MultimapOuter {
                fixed_key_size,
                fixed_value_size,
            } => Some(VerifyRole::MultimapOuter {
                fixed_key_size,
                fixed_value_size,
            }),
            TreeKind::SystemMaster | TreeKind::SystemSavepoint | TreeKind::SystemFreed => None,
            #[cfg(debug_assertions)]
            TreeKind::SystemDebugAllocated => None,
        }
    }
}

// Canonical role for Merkle subtree deduplication across `data_root` and persistent savepoints.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
enum VerifyRole {
    MasterTableTree,
    Normal {
        fixed_key_size: Option<usize>,
        fixed_value_size: Option<usize>,
    },
    MultimapOuter {
        fixed_key_size: Option<usize>,
        fixed_value_size: Option<usize>,
    },
}

#[cfg(feature = "std")]
type RoleMap<K, V> = std::collections::HashMap<K, V>;
#[cfg(not(feature = "std"))]
type RoleMap<K, V> = alloc::collections::BTreeMap<K, V>;

#[derive(Copy, Clone)]
struct RoleEntry {
    kind: TreeKind,
    verify_role_id: u32,
}

struct RoleTable {
    roles: Vec<RoleEntry>,
    kind_to_role: RoleMap<TreeKind, u32>,
    verify_role_to_id: RoleMap<VerifyRole, u32>,
}

impl RoleTable {
    fn new() -> Self {
        Self {
            roles: Vec::new(),
            kind_to_role: RoleMap::new(),
            verify_role_to_id: RoleMap::new(),
        }
    }

    fn intern(&mut self, kind: TreeKind) -> u32 {
        if let Some(&id) = self.kind_to_role.get(&kind) {
            return id;
        }
        let next_verify_id = u32::try_from(self.verify_role_to_id.len()).unwrap();
        let verify_role_id = match kind.verify_role() {
            Some(vr) => *self.verify_role_to_id.entry(vr).or_insert(next_verify_id),
            None => u32::MAX,
        };
        let id = u32::try_from(self.roles.len()).unwrap();
        self.roles.push(RoleEntry {
            kind,
            verify_role_id,
        });
        self.kind_to_role.insert(kind, id);
        id
    }

    #[inline]
    fn get(&self, role_id: u32) -> RoleEntry {
        self.roles[role_id as usize]
    }
}

impl ScanGeometry {
    fn validate_and_address(&self, page: PageNumber) -> Result<Range<u64>> {
        if page.page_order > MAX_MAX_PAGE_ORDER {
            return Err(StorageError::Corrupted(format!(
                "Page {page:?} has order greater than the maximum of {MAX_MAX_PAGE_ORDER}"
            )));
        }

        if self.enforce_layout_bounds {
            if page.region >= self.layout.num_regions() {
                return Err(StorageError::Corrupted(format!(
                    "Page {page:?} is in region {}, but the database has {} region(s)",
                    page.region,
                    self.layout.num_regions()
                )));
            }
            let region_pages = u64::from(self.layout.region_layout(page.region).num_pages());
            let end_page = (u64::from(page.page_index) + 1) << page.page_order;
            if end_page > region_pages {
                return Err(StorageError::Corrupted(format!(
                    "Page {page:?} extends past the end of its region, which has {region_pages} pages"
                )));
            }
        }

        let page_bytes = (1u64 << page.page_order)
            .checked_mul(u64::from(self.page_size))
            .ok_or_else(|| StorageError::Corrupted(format!("Page {page:?} byte size overflow")))?;
        if usize::try_from(page_bytes).is_err() {
            return Err(StorageError::Corrupted(format!(
                "Page {page:?} byte size {page_bytes} exceeds addressable memory"
            )));
        }
        let regional_offset = u64::from(page.page_index)
            .checked_mul(page_bytes)
            .and_then(|off| self.region_header_size.checked_add(off))
            .ok_or_else(|| StorageError::Corrupted(format!("Page {page:?} offset overflow")))?;
        let regional_end = regional_offset
            .checked_add(page_bytes)
            .ok_or_else(|| StorageError::Corrupted(format!("Page {page:?} offset overflow")))?;
        if regional_end > self.region_size {
            return Err(StorageError::Corrupted(format!(
                "Page {page:?} extends past its region size {}",
                self.region_size
            )));
        }
        let start = u64::from(page.region)
            .checked_mul(self.region_size)
            .and_then(|base| u64::from(self.page_size).checked_add(base))
            .and_then(|off| off.checked_add(regional_offset))
            .ok_or_else(|| {
                StorageError::Corrupted(format!("Page {page:?} file offset overflow"))
            })?;
        let end = start
            .checked_add(page_bytes)
            .ok_or_else(|| StorageError::Corrupted(format!("Page {page:?} file end overflow")))?;
        if end > self.file_len {
            return Err(StorageError::Corrupted(format!(
                "Page {page:?} extends past end of file ({end} > {})",
                self.file_len
            )));
        }

        Ok(start..end)
    }

    // Computes the byte range for a page already validated by `validate_and_address`.
    #[inline]
    fn address_range_validated(&self, page: PageNumber) -> Range<u64> {
        let page_bytes = (1u64 << page.page_order) * u64::from(self.page_size);
        let regional_start = self.region_header_size + u64::from(page.page_index) * page_bytes;
        let start =
            u64::from(self.page_size) + u64::from(page.region) * self.region_size + regional_start;
        start..(start + page_bytes)
    }

    fn page_capacity(&self) -> u64 {
        let page_size = u64::from(self.page_size);
        if self.enforce_layout_bounds {
            self.layout.usable_bytes() / page_size
        } else {
            self.file_len / page_size
        }
    }
}

fn mark_page_bits(words: &mut [u64], page: PageNumber) -> Result<()> {
    let start = page.page_index << page.page_order;
    match page.page_order {
        0 => {
            let w = (start / 64) as usize;
            let mask = 1u64 << (start % 64);
            if words[w] & mask != 0 {
                return Err(StorageError::Corrupted(format!(
                    "Page {page:?} overlaps a page that is already allocated"
                )));
            }
            words[w] |= mask;
        }
        1..=6 => {
            // Alignment guarantees `start % 64 + count <= 64`, so the span stays within one u64.
            let count = 1u32 << page.page_order;
            let w = (start / 64) as usize;
            let bit = start % 64;
            let mask = if count == 64 {
                u64::MAX
            } else {
                ((1u64 << count) - 1) << bit
            };
            if words[w] & mask != 0 {
                return Err(StorageError::Corrupted(format!(
                    "Page {page:?} overlaps a page that is already allocated"
                )));
            }
            words[w] |= mask;
        }
        _ => {
            // Order >= 7 spans a whole number of 64-bit words starting on a word boundary.
            let count = 1u32 << page.page_order;
            let w_start = (start / 64) as usize;
            let w_end = ((start + count) / 64) as usize;
            for &word in &words[w_start..w_end] {
                if word != 0 {
                    return Err(StorageError::Corrupted(format!(
                        "Page {page:?} overlaps a page that is already allocated"
                    )));
                }
            }
            for word in &mut words[w_start..w_end] {
                *word = u64::MAX;
            }
        }
    }
    Ok(())
}

// Lazy per-region bitset for per-savepoint uniqueness and overlap detection.
// Uses at most 1 bit per page (128 KiB per touched 4 GiB region) and is reused across savepoints.
struct SavepointSeen {
    layout: DatabaseLayout,
    regions: Vec<Vec<u64>>,
    dirty: Vec<bool>,
    touched: Vec<usize>,
}

impl SavepointSeen {
    fn new(layout: DatabaseLayout) -> Self {
        let num_regions = layout.num_regions() as usize;
        Self {
            layout,
            regions: vec![Vec::new(); num_regions],
            dirty: vec![false; num_regions],
            touched: Vec::new(),
        }
    }

    fn clear(&mut self) {
        for r in self.touched.drain(..) {
            self.regions[r].fill(0);
            self.dirty[r] = false;
        }
    }

    fn mark_seen(&mut self, page: PageNumber) -> Result<()> {
        let r = page.region as usize;
        if self.regions[r].is_empty() {
            let pages = self.layout.region_layout(page.region).num_pages();
            self.regions[r] = vec![0u64; pages.div_ceil(64) as usize];
        }
        if !self.dirty[r] {
            self.dirty[r] = true;
            self.touched.push(r);
        }
        mark_page_bits(&mut self.regions[r], page)
    }
}

struct RegionOccupancy {
    layout: DatabaseLayout,
    occupied: Vec<Vec<u64>>,
    #[cfg(debug_assertions)]
    allocated_pages: PageNumberHashSet,
}

impl RegionOccupancy {
    fn new(layout: DatabaseLayout) -> Self {
        let num_regions = layout.num_regions();
        let mut occupied = Vec::with_capacity(num_regions as usize);
        for r in 0..num_regions {
            let pages = layout.region_layout(r).num_pages();
            occupied.push(vec![0u64; pages.div_ceil(64) as usize]);
        }
        Self {
            layout,
            occupied,
            #[cfg(debug_assertions)]
            allocated_pages: PageNumberHashSet::default(),
        }
    }

    fn mark_allocated(&mut self, page: PageNumber) -> Result<()> {
        if page.page_order > MAX_MAX_PAGE_ORDER {
            return Err(StorageError::Corrupted(format!(
                "Page {page:?} has order greater than the maximum of {MAX_MAX_PAGE_ORDER}"
            )));
        }
        if page.region >= self.layout.num_regions() {
            return Err(StorageError::Corrupted(format!(
                "Page {page:?} is in region {}, but the database has {} region(s)",
                page.region,
                self.layout.num_regions()
            )));
        }
        let region_pages = u64::from(self.layout.region_layout(page.region).num_pages());
        let end_page = (u64::from(page.page_index) + 1) << page.page_order;
        if end_page > region_pages {
            return Err(StorageError::Corrupted(format!(
                "Page {page:?} extends past the end of its region, which has {region_pages} pages"
            )));
        }

        mark_page_bits(&mut self.occupied[page.region as usize], page)?;

        #[cfg(debug_assertions)]
        assert!(self.allocated_pages.insert(page));

        Ok(())
    }

    #[cfg(debug_assertions)]
    fn contains_debug_page(&self, page: PageNumber) -> bool {
        self.allocated_pages.contains(&page)
    }

    #[cfg(debug_assertions)]
    fn into_allocators(self) -> (Allocators, PageNumberHashSet) {
        (
            Allocators::from_occupied_bitmaps(self.layout, self.occupied),
            self.allocated_pages,
        )
    }

    #[cfg(not(debug_assertions))]
    fn into_allocators(self) -> Allocators {
        Allocators::from_occupied_bitmaps(self.layout, self.occupied)
    }
}

#[derive(Debug, Eq, PartialEq)]
struct ReadChunk {
    start_offset: u64,
    end_offset: u64,
    task_range: Range<usize>,
}

fn coalesce_tasks(tasks: &[ScanTask], geometry: &ScanGeometry) -> Vec<ReadChunk> {
    let mut chunks: Vec<ReadChunk> = Vec::new();
    for (i, task) in tasks.iter().enumerate() {
        let range = geometry.address_range_validated(task.page());
        if let Some(last) = chunks.last_mut() {
            let new_end = last.end_offset.max(range.end);
            let gap = range.start.saturating_sub(last.end_offset);
            if gap <= MAX_COALESCE_GAP && (new_end - last.start_offset) <= MAX_CHUNK_BYTES as u64 {
                last.end_offset = new_end;
                last.task_range.end = i + 1;
                continue;
            }
        }
        chunks.push(ReadChunk {
            start_offset: range.start,
            end_offset: range.end,
            task_range: i..i + 1,
        });
    }
    chunks
}

#[derive(Copy, Clone)]
struct VerifiedEntry {
    checksum: [u64; 2],
    verify_role_id: u32,
    // Upper bound on subtree height below this node (0 for leaves).
    max_subtree_height: u8,
}

#[derive(Copy, Clone, Default)]
struct StagingBudget {
    branches: usize,
    leaves: usize,
}

struct VerifiedSubtreeCache {
    entries: FastHashMapU64<VerifiedEntry>,
    cached_branches: usize,
    cached_leaves: usize,
}

impl VerifiedSubtreeCache {
    fn new() -> Self {
        Self {
            entries: FastHashMapU64::default(),
            cached_branches: 0,
            cached_leaves: 0,
        }
    }

    fn remaining_budget(&self) -> StagingBudget {
        StagingBudget {
            branches: MAX_VERIFIED_BRANCH_CACHE.saturating_sub(self.cached_branches),
            leaves: MAX_VERIFIED_LEAF_CACHE.saturating_sub(self.cached_leaves),
        }
    }

    fn contains_valid(
        &self,
        page: PageNumber,
        checksum: Checksum,
        verify_role_id: u32,
        depth: u8,
    ) -> Option<u8> {
        if verify_role_id == u32::MAX {
            return None;
        }
        let entry = self.entries.get(&pack_page(page))?;
        (entry.verify_role_id == verify_role_id
            && entry.checksum == pack_checksum(checksum)
            && usize::from(depth) + usize::from(entry.max_subtree_height) < MAX_BTREE_DEPTH)
            .then_some(entry.max_subtree_height)
    }

    // Commits staged entries only after their containing tree verified cleanly.
    fn commit_staged(&mut self, staged: &[(u64, [u64; 2], u32, u8, bool)], max_depth_seen: u8) {
        for &(packed_page, checksum, verify_role_id, node_depth, is_leaf) in staged {
            if verify_role_id == u32::MAX {
                continue;
            }
            let (count, cap) = if is_leaf {
                (&mut self.cached_leaves, MAX_VERIFIED_LEAF_CACHE)
            } else {
                (&mut self.cached_branches, MAX_VERIFIED_BRANCH_CACHE)
            };
            if *count >= cap {
                continue;
            }
            if !self.entries.contains_key(&packed_page) {
                *count += 1;
            }
            let max_subtree_height = if is_leaf {
                0
            } else {
                max_depth_seen.saturating_sub(node_depth)
            };
            self.entries.insert(
                packed_page,
                VerifiedEntry {
                    checksum,
                    verify_role_id,
                    max_subtree_height,
                },
            );
        }
    }
}

pub(crate) struct ProgressReporter<'a> {
    callback: &'a (dyn Fn(&mut RepairSession) + 'static),
    last_reported: f64,
    bytes_scanned: u64,
    estimated_total_bytes: u64,
    range_start: f64,
    range_end: f64,
}

impl<'a> ProgressReporter<'a> {
    pub(crate) fn new(
        callback: &'a (dyn Fn(&mut RepairSession) + 'static),
        estimated_total_bytes: u64,
    ) -> Self {
        Self {
            callback,
            last_reported: 0.0,
            bytes_scanned: 0,
            estimated_total_bytes: estimated_total_bytes.max(1),
            range_start: 0.0,
            range_end: 0.95,
        }
    }

    pub(crate) fn report_bytes(&mut self, added_bytes: u64) -> Result<(), DatabaseError> {
        self.bytes_scanned = self.bytes_scanned.saturating_add(added_bytes);
        #[allow(clippy::cast_precision_loss)]
        let frac = (self.bytes_scanned as f64 / self.estimated_total_bytes as f64).min(1.0);
        let p = self.range_start + frac * (self.range_end - self.range_start);
        self.emit(p)
    }

    pub(crate) fn report_milestone(&mut self, min_progress: f64) -> Result<(), DatabaseError> {
        self.emit(min_progress)
    }

    pub(crate) fn reset_for_fallback(&mut self, new_estimated_total_bytes: u64) {
        self.range_start = self.last_reported;
        self.range_end = 0.95;
        self.bytes_scanned = 0;
        self.estimated_total_bytes = new_estimated_total_bytes.max(1);
    }

    fn emit(&mut self, progress: f64) -> Result<(), DatabaseError> {
        let clamped = progress.clamp(0.0, 0.999).max(self.last_reported);
        self.last_reported = clamped;
        let mut session = RepairSession::new(clamped);
        (self.callback)(&mut session);
        if session.aborted() {
            return Err(DatabaseError::RepairAborted);
        }
        Ok(())
    }
}

enum ScanFailure {
    Storage(StorageError),
    ChecksumMismatch,
}

impl ScanFailure {
    fn from_storage(err: StorageError) -> Self {
        ScanFailure::Storage(err)
    }

    // Non-corruption storage errors (e.g. I/O) always take precedence over corruption/checksum
    // failures so an I/O error cannot be misclassified as corruption and trigger 1PC fallback.
    // Root-cause I/O errors take precedence over `PreviousIo` triggered on another worker.
    fn priority(&self) -> u8 {
        match self {
            ScanFailure::ChecksumMismatch => 0,
            ScanFailure::Storage(StorageError::Corrupted(_)) => 1,
            ScanFailure::Storage(StorageError::PreviousIo) => 2,
            ScanFailure::Storage(_) => 3,
        }
    }

    fn merge(current: Option<Self>, incoming: Self) -> Option<Self> {
        match current {
            None => Some(incoming),
            Some(existing) => {
                if incoming.priority() > existing.priority() {
                    Some(incoming)
                } else {
                    Some(existing)
                }
            }
        }
    }

    fn into_storage_error(self) -> StorageError {
        match self {
            ScanFailure::Storage(err) => err,
            ScanFailure::ChecksumMismatch => {
                StorageError::Corrupted("Checksum verification failed".to_string())
            }
        }
    }
}

enum DiscoveredItem {
    Child {
        page: PageNumber,
        checksum: Checksum,
        role_id: u32,
        depth: u8,
    },
    TableRoot {
        header: BtreeHeader,
        kind: TreeKind,
    },
}

#[derive(Default)]
struct WorkerOutput {
    discovered: Vec<DiscoveredItem>,
    table_count: u64,
    savepoint_roots: Vec<Option<BtreeHeader>>,
    freed_pages: Vec<PageNumber>,
    #[cfg(debug_assertions)]
    debug_allocated_table_pages: Vec<PageNumber>,
    // (packed_page, checksum_words, verify_role_id, depth, is_leaf)
    verified: Vec<(u64, [u64; 2], u32, u8, bool)>,
    error: Option<ScanFailure>,
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum TableCheckMode {
    // Check checksums only (no freed-table extraction, no alignment check).
    ChecksumOnly,
    // Enforce alignment on user tables without extracting system freed tables.
    RebuildData,
    // Enforce alignment and extract DATA_FREED_TABLE / SYSTEM_FREED_TABLE (and debug allocated).
    RebuildSystem,
}

#[derive(Copy, Clone)]
struct ScanOptions {
    mode: TableCheckMode,
    track_verified_branches: bool,
    track_verified_leaves: bool,
    use_write_buffer: bool,
}

impl ScanOptions {
    fn collect_freed(self) -> bool {
        self.mode == TableCheckMode::RebuildSystem
    }

    fn enforce_table_alignment(self) -> bool {
        self.mode != TableCheckMode::ChecksumOnly
    }
}

#[derive(Copy, Clone)]
struct ChunkContext<'a> {
    mem: &'a TransactionalMemory,
    geometry: &'a ScanGeometry,
    roles: &'a RoleTable,
    options: ScanOptions,
}

fn process_page(
    task: &ScanTask,
    page_bytes: &[u8],
    roles: &RoleTable,
    options: ScanOptions,
    out: &mut WorkerOutput,
) -> core::result::Result<(), ScanFailure> {
    if page_bytes.len() < 4 {
        return Err(ScanFailure::ChecksumMismatch);
    }
    let role_entry = roles.get(task.role_id);
    let kind = role_entry.kind;
    let (fixed_key_size, fixed_value_size) = kind.key_value_widths();

    match page_bytes[0] {
        BRANCH => {
            if !verify_branch_checksum(page_bytes, task.checksum(), fixed_key_size) {
                return Err(ScanFailure::ChecksumMismatch);
            }
            let next_depth = usize::from(task.depth) + 1;
            if next_depth >= MAX_BTREE_DEPTH {
                return Err(ScanFailure::ChecksumMismatch);
            }
            let next_depth_u8 = u8::try_from(next_depth).unwrap();
            for (child_page, child_checksum) in branch_children_from_bytes(page_bytes) {
                out.discovered.push(DiscoveredItem::Child {
                    page: child_page,
                    checksum: child_checksum,
                    role_id: task.role_id,
                    depth: next_depth_u8,
                });
            }
            if options.track_verified_branches && role_entry.verify_role_id != u32::MAX {
                out.verified.push((
                    task.packed_page,
                    task.expected_checksum,
                    role_entry.verify_role_id,
                    task.depth,
                    false,
                ));
            }
            Ok(())
        }
        LEAF => {
            if !verify_leaf_checksum(
                page_bytes,
                task.checksum(),
                fixed_key_size,
                fixed_value_size,
            ) {
                return Err(ScanFailure::ChecksumMismatch);
            }
            match kind {
                TreeKind::Normal { .. } => {}
                TreeKind::DataMaster | TreeKind::SystemMaster | TreeKind::SavepointMaster => {
                    let accessor = LeafAccessor::new(page_bytes, None, None);
                    let num_pairs = accessor.num_pairs();
                    out.table_count += num_pairs as u64;
                    for i in 0..num_pairs {
                        let entry = accessor.checked_entry(i).ok_or_else(|| {
                            ScanFailure::Storage(StorageError::Corrupted(
                                "Corrupted master table leaf entry".to_string(),
                            ))
                        })?;
                        let name = core::str::from_utf8(entry.key()).map_err(|_| {
                            ScanFailure::Storage(StorageError::Corrupted(
                                "Corrupted table name UTF-8".to_string(),
                            ))
                        })?;
                        let def = InternalTableDefinition::try_from_bytes(entry.value())
                            .map_err(ScanFailure::from_storage)?;

                        if matches!(kind, TreeKind::SystemMaster) {
                            if name == SAVEPOINT_TABLE.name() {
                                def.check_match::<SavepointId, SerializedSavepoint<'static>>(
                                    TableType::Normal,
                                    name,
                                )
                                .map_err(|_| {
                                    ScanFailure::Storage(StorageError::Corrupted(format!(
                                        "Unable to open {name}"
                                    )))
                                })?;
                                if let Some(header) = def.private_get_root() {
                                    out.discovered.push(DiscoveredItem::TableRoot {
                                        header,
                                        kind: TreeKind::SystemSavepoint,
                                    });
                                }
                                continue;
                            }
                            if options.collect_freed()
                                && (name == DATA_FREED_TABLE.name()
                                    || name == SYSTEM_FREED_TABLE.name())
                            {
                                def.check_match::<TransactionIdWithPagination, PageList>(
                                    TableType::Normal,
                                    name,
                                )
                                .map_err(|_| {
                                    ScanFailure::Storage(StorageError::Corrupted(format!(
                                        "Unable to open {name}"
                                    )))
                                })?;
                                if let Some(header) = def.private_get_root() {
                                    out.discovered.push(DiscoveredItem::TableRoot {
                                        header,
                                        kind: TreeKind::SystemFreed,
                                    });
                                }
                                continue;
                            }
                            #[cfg(debug_assertions)]
                            if options.collect_freed() && name == DATA_ALLOCATED_TABLE.name() {
                                def.check_match::<TransactionIdWithPagination, PageList>(
                                    TableType::Normal,
                                    name,
                                )
                                .map_err(|_| {
                                    ScanFailure::Storage(StorageError::Corrupted(
                                        "Allocated pages table corrupted".to_string(),
                                    ))
                                })?;
                                if let Some(header) = def.private_get_root() {
                                    out.discovered.push(DiscoveredItem::TableRoot {
                                        header,
                                        kind: TreeKind::SystemDebugAllocated,
                                    });
                                }
                                continue;
                            }
                        }

                        if options.enforce_table_alignment()
                            && def.check_match_untyped(def.get_type(), name).is_err()
                        {
                            return Err(ScanFailure::Storage(StorageError::Corrupted(
                                "Internal corruption".to_string(),
                            )));
                        }

                        match def {
                            InternalTableDefinition::Normal {
                                table_root: Some(header),
                                fixed_key_size,
                                fixed_value_size,
                                ..
                            } => {
                                out.discovered.push(DiscoveredItem::TableRoot {
                                    header,
                                    kind: TreeKind::Normal {
                                        fixed_key_size,
                                        fixed_value_size,
                                    },
                                });
                            }
                            InternalTableDefinition::Multimap {
                                table_root: Some(header),
                                fixed_key_size,
                                fixed_value_size,
                                ..
                            } => {
                                out.discovered.push(DiscoveredItem::TableRoot {
                                    header,
                                    kind: TreeKind::MultimapOuter {
                                        fixed_key_size,
                                        fixed_value_size,
                                    },
                                });
                            }
                            InternalTableDefinition::Normal {
                                table_root: None, ..
                            }
                            | InternalTableDefinition::Multimap {
                                table_root: None, ..
                            } => {}
                        }
                    }
                }
                TreeKind::MultimapOuter {
                    fixed_key_size,
                    fixed_value_size,
                } => {
                    let accessor = LeafAccessor::new(
                        page_bytes,
                        fixed_key_size,
                        DynamicCollection::<()>::fixed_width_with(fixed_value_size),
                    );
                    for i in 0..accessor.num_pairs() {
                        let entry = accessor.checked_entry(i).ok_or_else(|| {
                            ScanFailure::Storage(StorageError::Corrupted(
                                "Corrupted multimap leaf entry".to_string(),
                            ))
                        })?;
                        let val = entry.value();
                        let Some(&tag) = val.first() else {
                            return Err(ScanFailure::Storage(StorageError::Corrupted(
                                "Empty DynamicCollection value".to_string(),
                            )));
                        };
                        match tag {
                            LEAF => {}
                            DYNAMIC_COLLECTION_SUBTREE_V2 => {
                                let needed = 1 + BtreeHeader::serialized_size();
                                let Some(header_bytes) = val.get(1..needed) else {
                                    return Err(ScanFailure::Storage(StorageError::Corrupted(
                                        "Truncated DynamicCollection subtree header".to_string(),
                                    )));
                                };
                                let header =
                                    BtreeHeader::from_le_bytes(header_bytes.try_into().unwrap());
                                out.discovered.push(DiscoveredItem::TableRoot {
                                    header,
                                    kind: TreeKind::Normal {
                                        fixed_key_size: fixed_value_size,
                                        fixed_value_size: <() as Value>::fixed_width(),
                                    },
                                });
                            }
                            _ => {
                                return Err(ScanFailure::Storage(StorageError::Corrupted(
                                    format!("Invalid DynamicCollection tag {tag}"),
                                )));
                            }
                        }
                    }
                }
                TreeKind::SystemSavepoint => {
                    let accessor = LeafAccessor::new(
                        page_bytes,
                        SavepointId::fixed_width(),
                        SerializedSavepoint::fixed_width(),
                    );
                    for i in 0..accessor.num_pairs() {
                        let entry = accessor.checked_entry(i).ok_or_else(|| {
                            ScanFailure::Storage(StorageError::Corrupted(
                                "Corrupted savepoint leaf entry".to_string(),
                            ))
                        })?;
                        let user_root = SerializedSavepoint::Ref(entry.value())
                            .get_user_root()
                            .map_err(ScanFailure::from_storage)?;
                        out.savepoint_roots.push(user_root);
                    }
                }
                TreeKind::SystemFreed => {
                    let accessor = LeafAccessor::new(
                        page_bytes,
                        TransactionIdWithPagination::fixed_width(),
                        PageList::fixed_width(),
                    );
                    for i in 0..accessor.num_pairs() {
                        let entry = accessor.checked_entry(i).ok_or_else(|| {
                            ScanFailure::Storage(StorageError::Corrupted(
                                "Corrupted freed-page leaf entry".to_string(),
                            ))
                        })?;
                        let pages = PageList::from_bytes(entry.value())
                            .pages()
                            .map_err(ScanFailure::from_storage)?;
                        out.freed_pages.extend(pages);
                    }
                }
                #[cfg(debug_assertions)]
                TreeKind::SystemDebugAllocated => {
                    let accessor = LeafAccessor::new(
                        page_bytes,
                        TransactionIdWithPagination::fixed_width(),
                        PageList::fixed_width(),
                    );
                    for i in 0..accessor.num_pairs() {
                        let entry = accessor.checked_entry(i).ok_or_else(|| {
                            ScanFailure::Storage(StorageError::Corrupted(
                                "Corrupted allocated-page leaf entry".to_string(),
                            ))
                        })?;
                        let pages = PageList::from_bytes(entry.value())
                            .pages()
                            .map_err(ScanFailure::from_storage)?;
                        out.debug_allocated_table_pages.extend(pages);
                    }
                }
            }
            if options.track_verified_leaves && role_entry.verify_role_id != u32::MAX {
                out.verified.push((
                    task.packed_page,
                    task.expected_checksum,
                    role_entry.verify_role_id,
                    task.depth,
                    true,
                ));
            }
            Ok(())
        }
        _ => Err(ScanFailure::ChecksumMismatch),
    }
}

fn process_chunk(
    ctx: ChunkContext<'_>,
    tasks: &[ScanTask],
    chunk: &ReadChunk,
    scratch: &mut Vec<u8>,
    out: &mut WorkerOutput,
) -> core::result::Result<(), ScanFailure> {
    let chunk_len = usize::try_from(chunk.end_offset - chunk.start_offset).unwrap();
    if scratch.len() < chunk_len {
        scratch.resize(chunk_len, 0);
    }
    ctx.mem
        .read_direct_into(chunk.start_offset, &mut scratch[..chunk_len])
        .map_err(ScanFailure::from_storage)?;

    for task in &tasks[chunk.task_range.clone()] {
        let range = ctx.geometry.address_range_validated(task.page());
        let rel_start = usize::try_from(range.start - chunk.start_offset).unwrap();
        let rel_end = usize::try_from(range.end - chunk.start_offset).unwrap();
        process_page(
            task,
            &scratch[rel_start..rel_end],
            ctx.roles,
            ctx.options,
            out,
        )?;
    }

    // Release transient extra capacity after processing an order > 0 page larger than MAX_CHUNK_BYTES.
    if scratch.len() > MAX_CHUNK_BYTES {
        scratch.truncate(MAX_CHUNK_BYTES);
        scratch.shrink_to_fit();
    }

    Ok(())
}

fn execute_chunks(
    ctx: ChunkContext<'_>,
    tasks: &[ScanTask],
    chunks: &[ReadChunk],
    subwave_bytes: u64,
    scratch: &mut Vec<u8>,
) -> Vec<WorkerOutput> {
    if chunks.is_empty() {
        return Vec::new();
    }

    #[cfg(all(feature = "std", not(target_family = "wasm")))]
    {
        if subwave_bytes >= PARALLEL_THRESHOLD_BYTES && chunks.len() >= PARALLEL_MIN_CHUNKS {
            let max_workers = std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1)
                .min(MAX_RECOVERY_THREADS)
                .min(chunks.len() / 2)
                .max(1);
            if max_workers > 1 {
                let next_chunk = AtomicUsize::new(0);
                let stop = AtomicBool::new(false);
                let mut outputs: Vec<WorkerOutput> =
                    (0..max_workers).map(|_| WorkerOutput::default()).collect();

                std::thread::scope(|scope| {
                    for out in &mut outputs {
                        let next_chunk = &next_chunk;
                        let stop = &stop;
                        scope.spawn(move || {
                            let mut local_scratch: Vec<u8> = Vec::new();
                            while !stop.load(Ordering::Relaxed) {
                                let idx = next_chunk.fetch_add(1, Ordering::Relaxed);
                                if idx >= chunks.len() {
                                    break;
                                }
                                if let Err(err) =
                                    process_chunk(ctx, tasks, &chunks[idx], &mut local_scratch, out)
                                {
                                    out.error = ScanFailure::merge(out.error.take(), err);
                                    stop.store(true, Ordering::Relaxed);
                                    break;
                                }
                            }
                        });
                    }
                });
                return outputs;
            }
        }
    }

    let _ = subwave_bytes;
    let mut out = WorkerOutput::default();
    for chunk in chunks {
        if let Err(err) = process_chunk(ctx, tasks, chunk, scratch, &mut out) {
            out.error = ScanFailure::merge(out.error.take(), err);
            break;
        }
    }
    vec![out]
}

// Controls per-page admission (duplicate/overlap detection, budget, and Merkle cache deduplication).
enum Admission<'a> {
    Occupancy(&'a mut RegionOccupancy),
    Savepoint {
        seen: &'a mut SavepointSeen,
        cache: &'a VerifiedSubtreeCache,
    },
    ChecksumOnly {
        budget: u64,
        cache: Option<&'a VerifiedSubtreeCache>,
    },
}

enum AdmitOutcome {
    Enqueue,
    SkipCached(u8),
    Failure(ScanFailure),
}

impl Admission<'_> {
    fn admit(
        &mut self,
        page: PageNumber,
        checksum: Checksum,
        verify_role_id: u32,
        depth: u8,
        geometry: &ScanGeometry,
    ) -> AdmitOutcome {
        if usize::from(depth) >= MAX_BTREE_DEPTH {
            return AdmitOutcome::Failure(ScanFailure::ChecksumMismatch);
        }
        if let Err(err) = geometry.validate_and_address(page) {
            return AdmitOutcome::Failure(ScanFailure::Storage(err));
        }

        match self {
            Admission::Occupancy(occ) => match occ.mark_allocated(page) {
                Ok(()) => AdmitOutcome::Enqueue,
                Err(err) => AdmitOutcome::Failure(ScanFailure::Storage(err)),
            },
            Admission::Savepoint { seen, cache } => {
                if let Err(err) = seen.mark_seen(page) {
                    return AdmitOutcome::Failure(ScanFailure::Storage(err));
                }
                if let Some(cached_height) =
                    cache.contains_valid(page, checksum, verify_role_id, depth)
                {
                    return AdmitOutcome::SkipCached(cached_height);
                }
                AdmitOutcome::Enqueue
            }
            Admission::ChecksumOnly { budget, cache } => {
                if *budget == 0 {
                    return AdmitOutcome::Failure(ScanFailure::ChecksumMismatch);
                }
                *budget -= 1;
                if let Some(cache) = cache
                    && let Some(cached_height) =
                        cache.contains_valid(page, checksum, verify_role_id, depth)
                {
                    return AdmitOutcome::SkipCached(cached_height);
                }
                AdmitOutcome::Enqueue
            }
        }
    }
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum LevelKind {
    Unknown,
    Branches,
    Leaves,
}

struct TreeScanResult {
    table_count: u64,
    savepoint_roots: Vec<Option<BtreeHeader>>,
    #[cfg(debug_assertions)]
    debug_allocated_table_pages: Vec<PageNumber>,
    staged_verified: Vec<(u64, [u64; 2], u32, u8, bool)>,
    max_depth_seen: u8,
}

#[allow(clippy::too_many_arguments)]
fn scan_tree(
    mem: &TransactionalMemory,
    geometry: &ScanGeometry,
    roles: &mut RoleTable,
    root: BtreeHeader,
    root_kind: TreeKind,
    options: ScanOptions,
    mut staging_budget: StagingBudget,
    admission: &mut Admission<'_>,
    mut progress: Option<&mut ProgressReporter<'_>>,
) -> core::result::Result<TreeScanResult, TreeScanError> {
    let root_role_id = roles.intern(root_kind);
    let root_verify_role_id = roles.get(root_role_id).verify_role_id;
    let mut levels: Vec<Vec<ScanTask>> = vec![Vec::new()];
    let mut level_kinds: Vec<LevelKind> = vec![LevelKind::Unknown];

    match admission.admit(root.root, root.checksum, root_verify_role_id, 0, geometry) {
        AdmitOutcome::Enqueue => {
            levels[0].push(ScanTask::new(root.root, root.checksum, root_role_id, 0));
        }
        AdmitOutcome::SkipCached(cached_height) => {
            return Ok(TreeScanResult {
                table_count: 0,
                savepoint_roots: Vec::new(),
                #[cfg(debug_assertions)]
                debug_allocated_table_pages: Vec::new(),
                staged_verified: Vec::new(),
                max_depth_seen: cached_height,
            });
        }
        AdmitOutcome::Failure(err) => return Err(TreeScanError::Scan(err)),
    }

    let mut result = TreeScanResult {
        table_count: 0,
        savepoint_roots: Vec::new(),
        #[cfg(debug_assertions)]
        debug_allocated_table_pages: Vec::new(),
        staged_verified: Vec::new(),
        max_depth_seen: 0,
    };
    let mut scratch: Vec<u8> = Vec::new();
    let mut disk_tasks: Vec<ScanTask> = Vec::new();

    while let Some(depth) = levels.iter().rposition(|lvl| !lvl.is_empty()) {
        // Probe unseen levels and cap known branch levels (and depth 0) at MAX_BRANCH_EXPAND_BATCH
        // so expanding a wave cannot blow up `levels[depth + 1]` beyond `MAX_BATCH_TASKS`.
        let cap = if (depth == 0 || level_kinds[depth] != LevelKind::Leaves)
            && levels[depth].len() > MAX_BRANCH_EXPAND_BATCH
        {
            MAX_BRANCH_EXPAND_BATCH
        } else {
            MAX_BATCH_TASKS
        };
        let mut batch = if levels[depth].len() > cap {
            let split_at = levels[depth].len() - cap;
            levels[depth].split_off(split_at)
        } else {
            core::mem::take(&mut levels[depth])
        };

        batch.sort_unstable_by_key(ScanTask::physical_sort_key);

        let mut buffered_out = WorkerOutput::default();
        let mut buffered_bytes = 0u64;
        let tasks_to_read: &[ScanTask] = if options.use_write_buffer {
            let mut buffered_options = options;
            buffered_options.track_verified_branches =
                options.track_verified_branches && staging_budget.branches > 0;
            buffered_options.track_verified_leaves =
                options.track_verified_leaves && staging_budget.leaves > 0;
            disk_tasks.clear();
            for task in &batch {
                let range = geometry.address_range_validated(task.page());
                let len = usize::try_from(range.end - range.start).unwrap();
                match mem.get_buffered_write(range.start, len) {
                    Ok(Some(arc)) => {
                        buffered_bytes += range.end - range.start;
                        if let Err(err) =
                            process_page(task, &arc, roles, buffered_options, &mut buffered_out)
                        {
                            buffered_out.error = ScanFailure::merge(buffered_out.error.take(), err);
                            break;
                        }
                    }
                    Ok(None) => disk_tasks.push(*task),
                    Err(err) => {
                        buffered_out.error = ScanFailure::merge(
                            buffered_out.error.take(),
                            ScanFailure::Storage(err),
                        );
                        break;
                    }
                }
            }
            if let Some(err) = buffered_out.error.take() {
                return Err(TreeScanError::Scan(err));
            }
            &disk_tasks
        } else {
            &batch
        };

        let mut produced_children = false;
        merge_worker_output(
            buffered_out,
            depth,
            geometry,
            roles,
            admission,
            &mut staging_budget,
            &mut levels,
            &mut level_kinds,
            &mut produced_children,
            &mut result,
        )?;

        let chunks = coalesce_tasks(tasks_to_read, geometry);
        let mut chunk_start = 0;
        let mut first_subwave = true;
        while chunk_start < chunks.len() {
            let mut chunk_end = chunk_start;
            let mut subwave_bytes = 0u64;
            while chunk_end < chunks.len() {
                let c_bytes = chunks[chunk_end].end_offset - chunks[chunk_end].start_offset;
                if chunk_end > chunk_start && subwave_bytes + c_bytes > CALLBACK_SUBWAVE_BYTES {
                    break;
                }
                subwave_bytes += c_bytes;
                chunk_end += 1;
            }

            let mut wave_options = options;
            wave_options.track_verified_branches =
                options.track_verified_branches && staging_budget.branches > 0;
            wave_options.track_verified_leaves =
                options.track_verified_leaves && staging_budget.leaves > 0;

            let outputs = execute_chunks(
                ChunkContext {
                    mem,
                    geometry,
                    roles,
                    options: wave_options,
                },
                tasks_to_read,
                &chunks[chunk_start..chunk_end],
                subwave_bytes,
                &mut scratch,
            );

            // Merge worker errors with deterministic priority before processing outputs.
            let mut merged_err: Option<ScanFailure> = None;
            let mut clean_outputs = Vec::with_capacity(outputs.len());
            for mut out in outputs {
                if let Some(err) = out.error.take() {
                    merged_err = ScanFailure::merge(merged_err, err);
                } else {
                    clean_outputs.push(out);
                }
            }
            if let Some(err) = merged_err {
                return Err(TreeScanError::Scan(err));
            }

            for out in clean_outputs {
                merge_worker_output(
                    out,
                    depth,
                    geometry,
                    roles,
                    admission,
                    &mut staging_budget,
                    &mut levels,
                    &mut level_kinds,
                    &mut produced_children,
                    &mut result,
                )?;
            }

            let reported = subwave_bytes + if first_subwave { buffered_bytes } else { 0 };
            first_subwave = false;
            if let Some(reporter) = progress.as_deref_mut() {
                reporter
                    .report_bytes(reported)
                    .map_err(TreeScanError::Aborted)?;
            }

            chunk_start = chunk_end;
            // If a mixed-height level unexpectedly expanded into a full child batch, return the
            // remaining tasks to `levels[depth]` so the deepest-first loop drains `depth + 1` now.
            if produced_children
                && chunk_start < chunks.len()
                && levels
                    .get(depth + 1)
                    .is_some_and(|lvl| lvl.len() >= MAX_BATCH_TASKS)
            {
                let remaining_start = chunks[chunk_start].task_range.start;
                levels[depth].extend_from_slice(&tasks_to_read[remaining_start..]);
                break;
            }
        }

        if chunks.is_empty()
            && buffered_bytes > 0
            && let Some(reporter) = progress.as_deref_mut()
        {
            reporter
                .report_bytes(buffered_bytes)
                .map_err(TreeScanError::Aborted)?;
        }

        if produced_children {
            level_kinds[depth] = LevelKind::Branches;
        } else if depth > 0 && level_kinds[depth] == LevelKind::Unknown {
            level_kinds[depth] = LevelKind::Leaves;
        }
    }

    Ok(result)
}

enum TreeScanError {
    Scan(ScanFailure),
    Aborted(DatabaseError),
}

#[allow(clippy::too_many_arguments)]
fn merge_worker_output(
    out: WorkerOutput,
    current_depth: usize,
    geometry: &ScanGeometry,
    roles: &mut RoleTable,
    admission: &mut Admission<'_>,
    staging_budget: &mut StagingBudget,
    levels: &mut Vec<Vec<ScanTask>>,
    level_kinds: &mut Vec<LevelKind>,
    produced_children: &mut bool,
    result: &mut TreeScanResult,
) -> core::result::Result<(), TreeScanError> {
    result.table_count += out.table_count;
    result.savepoint_roots.extend(out.savepoint_roots);
    if !out.freed_pages.is_empty()
        && let Admission::Occupancy(occ) = admission
    {
        for page in out.freed_pages {
            occ.mark_allocated(page)
                .map_err(|err| TreeScanError::Scan(ScanFailure::Storage(err)))?;
        }
    }
    #[cfg(debug_assertions)]
    result
        .debug_allocated_table_pages
        .extend(out.debug_allocated_table_pages);
    for entry in out.verified {
        let budget = if entry.4 {
            &mut staging_budget.leaves
        } else {
            &mut staging_budget.branches
        };
        if *budget == 0 {
            continue;
        }
        *budget -= 1;
        result.staged_verified.push(entry);
    }
    result.max_depth_seen = result
        .max_depth_seen
        .max(u8::try_from(current_depth).unwrap());

    for item in out.discovered {
        let (page, checksum, role_id, target_depth) = match item {
            DiscoveredItem::Child {
                page,
                checksum,
                role_id,
                depth,
            } => {
                *produced_children = true;
                (page, checksum, role_id, depth)
            }
            DiscoveredItem::TableRoot { header, kind } => {
                let role_id = roles.intern(kind);
                (header.root, header.checksum, role_id, 0u8)
            }
        };
        let verify_role_id = roles.get(role_id).verify_role_id;
        match admission.admit(page, checksum, verify_role_id, target_depth, geometry) {
            AdmitOutcome::Enqueue => {
                let d = usize::from(target_depth);
                if levels.len() <= d {
                    levels.resize_with(d + 1, Vec::new);
                    level_kinds.resize(d + 1, LevelKind::Unknown);
                }
                result.max_depth_seen = result.max_depth_seen.max(target_depth);
                levels[d].push(ScanTask::new(page, checksum, role_id, target_depth));
            }
            AdmitOutcome::SkipCached(cached_height) => {
                result.max_depth_seen = result
                    .max_depth_seen
                    .max(target_depth.saturating_add(cached_height));
            }
            AdmitOutcome::Failure(err) => return Err(TreeScanError::Scan(err)),
        }
    }

    Ok(())
}

pub(crate) struct RecoveryOutput {
    pub(crate) allocators: Allocators,
    #[cfg(debug_assertions)]
    pub(crate) allocated_pages: PageNumberHashSet,
    pub(crate) recounted_data_root: Option<BtreeHeader>,
    pub(crate) recounted_system_root: Option<BtreeHeader>,
}

// Single-pass recovery engine: verifies every checksum (system tree, data tree, multimap
// subtrees, and Merkle-deduplicated persistent savepoints), rejects cycles/overlaps/OOB pages,
// recounts master table lengths, and reconstructs `Allocators` in O(N/64).
pub(crate) fn verify_and_rebuild_allocator(
    mem: &TransactionalMemory,
    data_root: Option<BtreeHeader>,
    system_root: Option<BtreeHeader>,
    use_write_buffer: bool,
    extra_allocated: &[PageNumber],
    mut progress: Option<&mut ProgressReporter<'_>>,
) -> Result<RecoveryOutput, DatabaseError> {
    let geometry = mem.scan_geometry()?;
    let mut occupancy = RegionOccupancy::new(geometry.layout);
    let mut roles = RoleTable::new();

    // Phase A: scan system_root first to discover persistent savepoints and mark freed-page tables
    // directly into `occupancy` as each wave completes.
    let (recounted_system_tables, savepoint_roots, debug_alloc_pages) =
        if let Some(sys_header) = system_root {
            let options = ScanOptions {
                mode: TableCheckMode::RebuildSystem,
                track_verified_branches: false,
                track_verified_leaves: false,
                use_write_buffer,
            };
            let mut admission = Admission::Occupancy(&mut occupancy);
            let res = scan_tree(
                mem,
                &geometry,
                &mut roles,
                sys_header,
                TreeKind::SystemMaster,
                options,
                StagingBudget::default(),
                &mut admission,
                progress.as_deref_mut(),
            )
            .map_err(|e| match e {
                TreeScanError::Scan(f) => DatabaseError::Storage(f.into_storage_error()),
                TreeScanError::Aborted(aborted) => aborted,
            })?;
            #[cfg(debug_assertions)]
            let debug_pages = res.debug_allocated_table_pages;
            #[cfg(not(debug_assertions))]
            let debug_pages: Vec<PageNumber> = Vec::new();
            (res.table_count, res.savepoint_roots, debug_pages)
        } else {
            (0, Vec::new(), Vec::new())
        };

    // Mark unpersisted pages before scanning data_root so overlaps are caught immediately.
    for &page in extra_allocated {
        occupancy.mark_allocated(page)?;
    }

    // Phase B: scan data_root; only record verified nodes if persistent savepoints exist.
    let has_savepoints = savepoint_roots.iter().any(Option::is_some);
    let mut verified_cache = has_savepoints.then(VerifiedSubtreeCache::new);

    let recounted_data_tables = if let Some(data_header) = data_root {
        let staging_budget = verified_cache.as_ref().map_or(
            StagingBudget::default(),
            VerifiedSubtreeCache::remaining_budget,
        );
        let options = ScanOptions {
            mode: TableCheckMode::RebuildData,
            track_verified_branches: staging_budget.branches > 0,
            track_verified_leaves: staging_budget.leaves > 0,
            use_write_buffer,
        };
        let mut admission = Admission::Occupancy(&mut occupancy);
        let res = scan_tree(
            mem,
            &geometry,
            &mut roles,
            data_header,
            TreeKind::DataMaster,
            options,
            staging_budget,
            &mut admission,
            progress.as_deref_mut(),
        )
        .map_err(|e| match e {
            TreeScanError::Scan(f) => DatabaseError::Storage(f.into_storage_error()),
            TreeScanError::Aborted(aborted) => aborted,
        })?;
        if let Some(cache) = verified_cache.as_mut() {
            cache.commit_staged(&res.staged_verified, res.max_depth_seen);
        }
        res.table_count
    } else {
        0
    };

    // Phase C: verify persistent savepoint roots, skipping subtrees already verified in data_root
    // or earlier savepoints.
    if let Some(cache) = verified_cache.as_mut() {
        let mut seen = SavepointSeen::new(geometry.layout);
        let mut sp_iter = savepoint_roots.into_iter().flatten().peekable();
        while let Some(sp_header) = sp_iter.next() {
            seen.clear();
            let has_more = sp_iter.peek().is_some();
            let staging_budget = if has_more {
                cache.remaining_budget()
            } else {
                StagingBudget::default()
            };
            let options = ScanOptions {
                mode: TableCheckMode::ChecksumOnly,
                track_verified_branches: staging_budget.branches > 0,
                track_verified_leaves: staging_budget.leaves > 0,
                use_write_buffer,
            };
            let res = {
                let mut admission = Admission::Savepoint {
                    seen: &mut seen,
                    cache,
                };
                scan_tree(
                    mem,
                    &geometry,
                    &mut roles,
                    sp_header,
                    TreeKind::SavepointMaster,
                    options,
                    staging_budget,
                    &mut admission,
                    progress.as_deref_mut(),
                )
                .map_err(|e| match e {
                    TreeScanError::Scan(f) => DatabaseError::Storage(f.into_storage_error()),
                    TreeScanError::Aborted(aborted) => aborted,
                })?
            };
            if has_more {
                cache.commit_staged(&res.staged_verified, res.max_depth_seen);
            }
        }
    }

    #[cfg(debug_assertions)]
    for page in debug_alloc_pages {
        assert!(
            occupancy.contains_debug_page(page),
            "DATA_ALLOCATED_TABLE page {page:?} was not marked allocated"
        );
    }
    #[cfg(not(debug_assertions))]
    let _ = debug_alloc_pages;

    // Phase D: O(N/64) bottom-up buddy allocator & region tracker construction.
    #[cfg(debug_assertions)]
    let (allocators, allocated_pages) = occupancy.into_allocators();
    #[cfg(not(debug_assertions))]
    let allocators = occupancy.into_allocators();

    let recounted_data_root =
        data_root.map(|h| BtreeHeader::new(h.root, h.checksum, recounted_data_tables));
    let recounted_system_root =
        system_root.map(|h| BtreeHeader::new(h.root, h.checksum, recounted_system_tables));

    Ok(RecoveryOutput {
        allocators,
        #[cfg(debug_assertions)]
        allocated_pages,
        recounted_data_root,
        recounted_system_root,
    })
}

// Checksum-only verification (allows non-cyclic shared pages while enforcing depth and page budget).
// Used by `verify_primary_checksums` and `verify_durable_state`.
pub(crate) fn verify_tree_checksums_only(
    mem: &TransactionalMemory,
    data_root: Option<BtreeHeader>,
    system_root: Option<BtreeHeader>,
    use_write_buffer: bool,
) -> Result<bool> {
    let geometry = mem.scan_geometry()?;
    let budget = geometry.page_capacity();
    let mut roles = RoleTable::new();

    let savepoint_roots = if let Some(sys_header) = system_root {
        let options = ScanOptions {
            mode: TableCheckMode::ChecksumOnly,
            track_verified_branches: false,
            track_verified_leaves: false,
            use_write_buffer,
        };
        let mut admission = Admission::ChecksumOnly {
            budget,
            cache: None,
        };
        match scan_tree(
            mem,
            &geometry,
            &mut roles,
            sys_header,
            TreeKind::SystemMaster,
            options,
            StagingBudget::default(),
            &mut admission,
            None,
        ) {
            Ok(res) => res.savepoint_roots,
            Err(TreeScanError::Scan(ScanFailure::ChecksumMismatch)) => return Ok(false),
            Err(TreeScanError::Scan(ScanFailure::Storage(err))) => return Err(err),
            Err(TreeScanError::Aborted(_)) => unreachable!(),
        }
    } else {
        Vec::new()
    };

    let has_savepoints = savepoint_roots.iter().any(Option::is_some);
    let mut verified_cache = has_savepoints.then(VerifiedSubtreeCache::new);

    if let Some(data_header) = data_root {
        let staging_budget = verified_cache.as_ref().map_or(
            StagingBudget::default(),
            VerifiedSubtreeCache::remaining_budget,
        );
        let options = ScanOptions {
            mode: TableCheckMode::ChecksumOnly,
            track_verified_branches: staging_budget.branches > 0,
            track_verified_leaves: staging_budget.leaves > 0,
            use_write_buffer,
        };
        let mut admission = Admission::ChecksumOnly {
            budget,
            cache: None,
        };
        match scan_tree(
            mem,
            &geometry,
            &mut roles,
            data_header,
            TreeKind::DataMaster,
            options,
            staging_budget,
            &mut admission,
            None,
        ) {
            Ok(res) => {
                if let Some(cache) = verified_cache.as_mut() {
                    cache.commit_staged(&res.staged_verified, res.max_depth_seen);
                }
            }
            Err(TreeScanError::Scan(ScanFailure::ChecksumMismatch)) => return Ok(false),
            Err(TreeScanError::Scan(ScanFailure::Storage(err))) => return Err(err),
            Err(TreeScanError::Aborted(_)) => unreachable!(),
        }
    }

    if let Some(cache) = verified_cache.as_mut() {
        let mut sp_iter = savepoint_roots.into_iter().flatten().peekable();
        while let Some(sp_header) = sp_iter.next() {
            let has_more = sp_iter.peek().is_some();
            let staging_budget = if has_more {
                cache.remaining_budget()
            } else {
                StagingBudget::default()
            };
            let options = ScanOptions {
                mode: TableCheckMode::ChecksumOnly,
                track_verified_branches: staging_budget.branches > 0,
                track_verified_leaves: staging_budget.leaves > 0,
                use_write_buffer,
            };
            let res = {
                let mut admission = Admission::ChecksumOnly {
                    budget,
                    cache: Some(cache),
                };
                match scan_tree(
                    mem,
                    &geometry,
                    &mut roles,
                    sp_header,
                    TreeKind::SavepointMaster,
                    options,
                    staging_budget,
                    &mut admission,
                    None,
                ) {
                    Ok(res) => res,
                    Err(TreeScanError::Scan(ScanFailure::ChecksumMismatch)) => return Ok(false),
                    Err(TreeScanError::Scan(ScanFailure::Storage(err))) => return Err(err),
                    Err(TreeScanError::Aborted(_)) => unreachable!(),
                }
            };
            if has_more {
                cache.commit_staged(&res.staged_verified, res.max_depth_seen);
            }
        }
    }

    Ok(true)
}

// Single-pass verification + table recount for `data_root` only (used by shared multi-process
// `ReadOnlyDatabase::verify_latest_commit`).
pub(crate) fn verify_data_tree_and_count(
    mem: &TransactionalMemory,
    data_root: Option<BtreeHeader>,
) -> Result<()> {
    let Some(data_header) = data_root else {
        return Ok(());
    };
    let geometry = mem.scan_geometry()?;
    let budget = geometry.page_capacity();
    let mut roles = RoleTable::new();
    let options = ScanOptions {
        mode: TableCheckMode::ChecksumOnly,
        track_verified_branches: false,
        track_verified_leaves: false,
        use_write_buffer: false,
    };
    let mut admission = Admission::ChecksumOnly {
        budget,
        cache: None,
    };
    let res = match scan_tree(
        mem,
        &geometry,
        &mut roles,
        data_header,
        TreeKind::DataMaster,
        options,
        StagingBudget::default(),
        &mut admission,
        None,
    ) {
        Ok(res) => res,
        Err(TreeScanError::Scan(ScanFailure::ChecksumMismatch)) => {
            return Err(StorageError::Corrupted(
                "Committed trees are corrupted".to_string(),
            ));
        }
        Err(TreeScanError::Scan(ScanFailure::Storage(err))) => return Err(err),
        Err(TreeScanError::Aborted(_)) => unreachable!(),
    };
    if res.table_count != data_header.length {
        return Err(StorageError::Corrupted(
            "Committed table counts do not match the database trees".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree_store::page_store::PAGE_SIZE;
    use crate::{
        Database, MultimapTableDefinition, ReadableDatabase, ReadableTable, TableDefinition,
    };

    fn test_geometry(pages_per_region: u32, num_regions: u32) -> ScanGeometry {
        let page_size = u32::try_from(PAGE_SIZE).unwrap();
        let total_usable =
            u64::from(pages_per_region) * u64::from(num_regions) * u64::from(page_size);
        let layout = DatabaseLayout::calculate(total_usable, pages_per_region, 0, page_size);
        ScanGeometry {
            page_size,
            region_size: layout.full_region_layout().len(),
            region_header_size: 0,
            layout,
            file_len: layout.len(),
            enforce_layout_bounds: true,
        }
    }

    #[test]
    fn coalesce_contiguous_gaps_and_large_pages() {
        let geom = test_geometry(4096, 1);
        // Contiguous pages 0, 1, 2; gap of 8 pages (32 KiB = MAX_COALESCE_GAP) to page 11;
        // gap of 9 pages (36 KiB > MAX_COALESCE_GAP) to page 21; duplicate page 21;
        // large order-8 page (1 MiB > MAX_CHUNK_BYTES) at index 1 (order-0 start 256).
        let pages = [
            PageNumber::new(0, 0, 0),
            PageNumber::new(0, 1, 0),
            PageNumber::new(0, 2, 0),
            PageNumber::new(0, 11, 0),
            PageNumber::new(0, 21, 0),
            PageNumber::new(0, 21, 0),
            PageNumber::new(0, 1, 8),
        ];
        let tasks: Vec<ScanTask> = pages
            .iter()
            .map(|&p| {
                geom.validate_and_address(p).unwrap();
                ScanTask::new(p, 0, 0, 0)
            })
            .collect();

        let chunks = coalesce_tasks(&tasks, &geom);
        assert_eq!(chunks.len(), 3);
        // Chunk 0: pages 0, 1, 2, 11 (gap 32 KiB bridged)
        assert_eq!(chunks[0].task_range, 0..4);
        assert_eq!(chunks[0].start_offset, PAGE_SIZE as u64);
        assert_eq!(chunks[0].end_offset, 13 * PAGE_SIZE as u64);
        // Chunk 1: page 21 + duplicate page 21
        assert_eq!(chunks[1].task_range, 4..6);
        assert_eq!(chunks[1].start_offset, 22 * PAGE_SIZE as u64);
        assert_eq!(chunks[1].end_offset, 23 * PAGE_SIZE as u64);
        // Chunk 2: order-8 large page (256 pages = 1 MiB)
        assert_eq!(chunks[2].task_range, 6..7);
        assert_eq!(
            chunks[2].end_offset - chunks[2].start_offset,
            256 * PAGE_SIZE as u64
        );
    }

    #[test]
    fn region_occupancy_detects_overlaps_and_oob() {
        let geom = test_geometry(512, 1);
        let mut occ = RegionOccupancy::new(geom.layout);

        // Order-0 mark & duplicate rejection
        occ.mark_allocated(PageNumber::new(0, 5, 0)).unwrap();
        let err = occ.mark_allocated(PageNumber::new(0, 5, 0)).unwrap_err();
        assert!(format!("{err}").contains("already allocated"));

        // Order-2 block [4..8) overlaps order-0 page 5
        let err = occ.mark_allocated(PageNumber::new(0, 1, 2)).unwrap_err();
        assert!(format!("{err}").contains("already allocated"));

        // Order-7 block [128..256) succeeds, then order-0 page 200 inside it fails
        occ.mark_allocated(PageNumber::new(0, 1, 7)).unwrap();
        let err = occ.mark_allocated(PageNumber::new(0, 200, 0)).unwrap_err();
        assert!(format!("{err}").contains("already allocated"));

        // Out-of-bounds region and page index rejected
        assert!(matches!(
            occ.mark_allocated(PageNumber::new(1, 0, 0)),
            Err(StorageError::Corrupted(_))
        ));
        assert!(matches!(
            occ.mark_allocated(PageNumber::new(0, 512, 0)),
            Err(StorageError::Corrupted(_))
        ));
    }

    #[test]
    fn verify_and_rebuild_handles_multimap_and_savepoints() {
        let table_def: TableDefinition<u64, &[u8]> = TableDefinition::new("normal");
        let multi_def: MultimapTableDefinition<u64, &[u8]> = MultimapTableDefinition::new("multi");

        let backend = crate::backends::InMemoryBackend::new();
        let db = Database::builder().create_with_backend(backend).unwrap();

        {
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(table_def).unwrap();
                for i in 0..200u64 {
                    t.insert(i, [u8::try_from(i).unwrap(); 128].as_slice())
                        .unwrap();
                }
                let mut m = txn.open_multimap_table(multi_def).unwrap();
                // Inline collection
                m.insert(1, b"small_a".as_slice()).unwrap();
                m.insert(1, b"small_b".as_slice()).unwrap();
                // Large SubtreeV2 collection
                for j in 0..100u64 {
                    let val = [u8::try_from(j).unwrap(); 128];
                    m.insert(2, val.as_slice()).unwrap();
                }
            }
            txn.commit().unwrap();
        }
        let sp_id = {
            let txn = db.begin_write().unwrap();
            let id = txn.persistent_savepoint().unwrap();
            txn.commit().unwrap();
            id
        };

        // Modify a small fraction so savepoint shares most subtrees with data_root
        {
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(table_def).unwrap();
                t.insert(0, [0xFFu8; 128].as_slice()).unwrap();
            }
            txn.commit().unwrap();
        }

        let mem = db.get_memory();
        let output = verify_and_rebuild_allocator(
            &mem,
            mem.get_data_root(),
            mem.get_system_root(),
            false,
            &[],
            None,
        )
        .unwrap();
        assert_eq!(output.recounted_data_root, mem.get_data_root());
        assert_eq!(output.recounted_system_root, mem.get_system_root());
        assert_eq!(output.allocators.xxh3_hash(), mem.allocator_hash());

        // Ensure savepoint is still restorable
        let txn = db.begin_write().unwrap();
        let sp = txn.get_persistent_savepoint(sp_id).unwrap();
        drop(txn);
        let mut txn = db.begin_write().unwrap();
        txn.restore_savepoint(&sp).unwrap();
        txn.commit().unwrap();

        let read_txn = db.begin_read().unwrap();
        let t = read_txn.open_table(table_def).unwrap();
        assert_eq!(t.get(0).unwrap().unwrap().value(), [0u8; 128].as_slice());
    }

    #[test]
    fn verified_subtree_cache_respects_role_checksum_and_depth() {
        let mut cache = VerifiedSubtreeCache::new();
        let page = PageNumber::new(0, 7, 0);
        let checksum: Checksum = 0xDEAD_BEEF_CAFE_BABE_0123_4567_89AB_CDEF;
        let staged = vec![(pack_page(page), pack_checksum(checksum), 2u32, 1u8, false)];
        cache.commit_staged(&staged, 5);

        // max_subtree_height = 5 - 1 = 4 -> depth 123 + 4 = 127 < 128 passes; 124 + 4 = 128 misses.
        assert_eq!(cache.contains_valid(page, checksum, 2, 0), Some(4));
        assert_eq!(cache.contains_valid(page, checksum, 2, 123), Some(4));
        assert_eq!(cache.contains_valid(page, checksum, 2, 124), None);
        // Wrong role or wrong checksum misses.
        assert_eq!(cache.contains_valid(page, checksum, 3, 0), None);
        assert_eq!(cache.contains_valid(page, checksum ^ 1, 2, 0), None);
        assert_eq!(cache.contains_valid(page, checksum, u32::MAX, 0), None);
    }

    #[derive(Clone, Debug, Default)]
    struct SharedMemoryBackend(alloc::sync::Arc<crate::sync::RwLock<Vec<u8>>>);

    impl SharedMemoryBackend {
        fn from_bytes(bytes: Vec<u8>) -> Self {
            Self(alloc::sync::Arc::new(crate::sync::RwLock::new(bytes)))
        }

        fn snapshot(&self) -> Vec<u8> {
            self.0.read().unwrap().clone()
        }

        fn write_bytes(&self, offset: u64, data: &[u8]) {
            let offset = usize::try_from(offset).unwrap();
            let mut guard = self.0.write().unwrap();
            if offset + data.len() > guard.len() {
                guard.resize(offset + data.len(), 0);
            }
            guard[offset..offset + data.len()].copy_from_slice(data);
        }
    }

    impl crate::StorageBackend for SharedMemoryBackend {
        fn len(&self) -> core::result::Result<u64, crate::BackendError> {
            Ok(self.0.read().unwrap().len() as u64)
        }

        fn read(
            &self,
            offset: u64,
            out: &mut [u8],
        ) -> core::result::Result<(), crate::BackendError> {
            let offset = usize::try_from(offset).unwrap();
            let guard = self.0.read().unwrap();
            if offset + out.len() > guard.len() {
                return Err(crate::BackendError::invalid_input("read past EOF"));
            }
            out.copy_from_slice(&guard[offset..offset + out.len()]);
            Ok(())
        }

        fn set_len(&self, len: u64) -> core::result::Result<(), crate::BackendError> {
            self.0
                .write()
                .unwrap()
                .resize(usize::try_from(len).unwrap(), 0);
            Ok(())
        }

        fn sync_data(&self) -> core::result::Result<(), crate::BackendError> {
            Ok(())
        }

        fn write(&self, offset: u64, data: &[u8]) -> core::result::Result<(), crate::BackendError> {
            self.write_bytes(offset, data);
            Ok(())
        }
    }

    fn make_u64_leaf(key: u64, value: u64) -> ([u8; PAGE_SIZE], Checksum) {
        let mut buf = [0u8; PAGE_SIZE];
        buf[0] = LEAF;
        buf[2..4].copy_from_slice(&1u16.to_le_bytes());
        buf[4..12].copy_from_slice(&key.to_le_bytes());
        buf[12..20].copy_from_slice(&value.to_le_bytes());
        let checksum = crate::tree_store::page_store::xxh3_checksum(&buf[..20]);
        (buf, checksum)
    }

    fn make_u64_branch(
        left: (PageNumber, Checksum),
        right: (PageNumber, Checksum),
        separator: u64,
    ) -> ([u8; PAGE_SIZE], Checksum) {
        let mut buf = [0u8; PAGE_SIZE];
        buf[0] = BRANCH;
        buf[2..4].copy_from_slice(&1u16.to_le_bytes());
        buf[8..24].copy_from_slice(&left.1.to_le_bytes());
        buf[24..40].copy_from_slice(&right.1.to_le_bytes());
        buf[40..48].copy_from_slice(&left.0.to_le_bytes());
        buf[48..56].copy_from_slice(&right.0.to_le_bytes());
        buf[56..64].copy_from_slice(&separator.to_le_bytes());
        let checksum = crate::tree_store::page_store::xxh3_checksum(&buf[..64]);
        (buf, checksum)
    }

    #[test]
    fn verified_subtree_cache_propagates_height_across_savepoint_hits() {
        // Grow a real database file so its geometry has enough pages for our synthetic trees.
        let backend = SharedMemoryBackend::default();
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();
        {
            let txn = db.begin_write().unwrap();
            let table_def: TableDefinition<u64, &[u8]> = TableDefinition::new("grow");
            let mut t = txn.open_table(table_def).unwrap();
            let payload = [0x11u8; 2048];
            for k in 0..320u64 {
                t.insert(k, payload.as_slice()).unwrap();
            }
            drop(t);
            txn.commit().unwrap();
        }
        let mem = db.get_memory();
        let geom = mem.scan_geometry().unwrap();
        assert!(geom.layout.region_layout(0).num_pages() >= 300);

        let next_page_idx = core::cell::Cell::new(1u32);
        let write_leaf = |key: u64| -> (PageNumber, Checksum) {
            let idx = next_page_idx.get();
            next_page_idx.set(idx + 1);
            let p = PageNumber::new(0, idx, 0);
            let (bytes, csum) = make_u64_leaf(key, key);
            let range = geom.validate_and_address(p).unwrap();
            backend.write_bytes(range.start, &bytes);
            (p, csum)
        };
        let write_branch = |left: (PageNumber, Checksum),
                            right: (PageNumber, Checksum)|
         -> (PageNumber, Checksum) {
            let idx = next_page_idx.get();
            next_page_idx.set(idx + 1);
            let p = PageNumber::new(0, idx, 0);
            let (bytes, csum) = make_u64_branch(left, right, 1);
            let range = geom.validate_and_address(p).unwrap();
            backend.write_bytes(range.start, &bytes);
            (p, csum)
        };

        // 1. data_root: branch B of height 10 (depths 0..=10).
        let mut cur = write_leaf(0);
        for i in 1..=10u64 {
            let right = write_leaf(i);
            cur = write_branch(cur, right);
        }
        let b_root = cur;

        // 2. SP1: root R1 (depth 0) -> left child B (depth 1, cached with height 10) + right leaf.
        let r1_right = write_leaf(100);
        let r1_root = write_branch(b_root, r1_right);

        // 3. SP2_ok: 116 branches above R1 (R1 at depth 116 -> deepest leaf at 127 < MAX_BTREE_DEPTH).
        //    SP2_too_deep: 117 branches above R1 (R1 at depth 117 -> deepest leaf at 128 == MAX_BTREE_DEPTH).
        let mut chain = r1_root;
        for i in 0..116u64 {
            let right = write_leaf(200 + i);
            chain = write_branch(chain, right);
        }
        let sp2_ok_root = chain;
        let sp2_too_deep_right = write_leaf(999);
        let sp2_too_deep_root = write_branch(sp2_ok_root, sp2_too_deep_right);

        let kind = TreeKind::Normal {
            fixed_key_size: Some(8),
            fixed_value_size: Some(8),
        };
        let mut roles = RoleTable::new();
        let mut cache = VerifiedSubtreeCache::new();
        let options = ScanOptions {
            mode: TableCheckMode::ChecksumOnly,
            track_verified_branches: true,
            track_verified_leaves: true,
            use_write_buffer: false,
        };

        // Scan data_root (B): caches B with max_subtree_height = 10.
        let data_res = {
            let mut occ = RegionOccupancy::new(geom.layout);
            let mut admission = Admission::Occupancy(&mut occ);
            scan_tree(
                &mem,
                &geom,
                &mut roles,
                BtreeHeader::new(b_root.0, b_root.1, 1),
                kind,
                options,
                cache.remaining_budget(),
                &mut admission,
                None,
            )
            .ok()
            .unwrap()
        };
        assert_eq!(data_res.max_depth_seen, 10);
        cache.commit_staged(&data_res.staged_verified, data_res.max_depth_seen);

        // Scan SP1 (R1): hits cache on B at depth 1 and must propagate height 1 + 10 = 11 to R1.
        let mut seen = SavepointSeen::new(geom.layout);
        let sp1_res = {
            let mut admission = Admission::Savepoint {
                seen: &mut seen,
                cache: &cache,
            };
            scan_tree(
                &mem,
                &geom,
                &mut roles,
                BtreeHeader::new(r1_root.0, r1_root.1, 1),
                kind,
                options,
                cache.remaining_budget(),
                &mut admission,
                None,
            )
            .ok()
            .unwrap()
        };
        assert_eq!(sp1_res.max_depth_seen, 11);
        cache.commit_staged(&sp1_res.staged_verified, sp1_res.max_depth_seen);

        let role_id = roles.intern(kind);
        let verify_role_id = roles.get(role_id).verify_role_id;
        assert_eq!(
            cache.contains_valid(r1_root.0, r1_root.1, verify_role_id, 116),
            Some(11)
        );
        assert_eq!(
            cache.contains_valid(r1_root.0, r1_root.1, verify_role_id, 117),
            None
        );

        // Scan SP2_ok (R1 at depth 116, max leaf depth 127 < 128): must succeed via cache hit.
        seen.clear();
        let sp2_ok_res = {
            let mut admission = Admission::Savepoint {
                seen: &mut seen,
                cache: &cache,
            };
            scan_tree(
                &mem,
                &geom,
                &mut roles,
                BtreeHeader::new(sp2_ok_root.0, sp2_ok_root.1, 1),
                kind,
                options,
                cache.remaining_budget(),
                &mut admission,
                None,
            )
            .ok()
            .unwrap()
        };
        assert_eq!(sp2_ok_res.max_depth_seen, 127);

        // Scan SP2_too_deep (R1 at depth 117, max leaf depth 128 >= MAX_BTREE_DEPTH): must reject.
        seen.clear();
        let sp2_err = {
            let mut admission = Admission::Savepoint {
                seen: &mut seen,
                cache: &cache,
            };
            scan_tree(
                &mem,
                &geom,
                &mut roles,
                BtreeHeader::new(sp2_too_deep_root.0, sp2_too_deep_root.1, 1),
                kind,
                options,
                cache.remaining_budget(),
                &mut admission,
                None,
            )
        };
        assert!(matches!(
            sp2_err,
            Err(TreeScanError::Scan(ScanFailure::ChecksumMismatch))
        ));

        // Verify staging enforces leaf budget while scanning (preserving all branch records).
        let capped_res = {
            let mut occ = RegionOccupancy::new(geom.layout);
            let mut admission = Admission::Occupancy(&mut occ);
            scan_tree(
                &mem,
                &geom,
                &mut roles,
                BtreeHeader::new(b_root.0, b_root.1, 1),
                kind,
                options,
                StagingBudget {
                    branches: 100,
                    leaves: 2,
                },
                &mut admission,
                None,
            )
            .ok()
            .unwrap()
        };
        let staged_leaves = capped_res.staged_verified.iter().filter(|e| e.4).count();
        let staged_branches = capped_res.staged_verified.iter().filter(|e| !e.4).count();
        assert_eq!(staged_leaves, 2);
        assert_eq!(staged_branches, 10);

        // Verify SavepointSeen rejects duplicate and overlapping multi-order pages and resets on clear().
        seen.clear();
        assert!(seen.mark_seen(PageNumber::new(0, 0, 2)).is_ok());
        assert!(seen.mark_seen(PageNumber::new(0, 3, 0)).is_err());
        seen.clear();
        assert!(seen.mark_seen(PageNumber::new(0, 3, 0)).is_ok());
    }

    #[test]
    fn oob_user_root_with_valid_slot_checksum_falls_back_cleanly() {
        const GOD_BYTE_OFFSET: usize = 9;
        const PRIMARY_BIT: u8 = 1;
        const TRANSACTION_0_OFFSET: usize = 64;
        const TRANSACTION_SIZE: usize = 128;
        const USER_ROOT_OFFSET: usize = 8;
        const SLOT_CHECKSUM_OFFSET: usize = 112;

        let table_def: TableDefinition<u64, &[u8]> = TableDefinition::new("data");
        let backend = SharedMemoryBackend::default();
        let unclean_image = {
            let db = Database::builder()
                .create_with_backend(backend.clone())
                .unwrap();
            {
                let txn = db.begin_write().unwrap();
                txn.open_table(table_def)
                    .unwrap()
                    .insert(1, b"commit1".as_slice())
                    .unwrap();
                txn.commit().unwrap();
            }
            {
                let txn = db.begin_write().unwrap();
                txn.open_table(table_def)
                    .unwrap()
                    .insert(2, b"commit2".as_slice())
                    .unwrap();
                txn.commit().unwrap();
            }
            backend.snapshot()
        };

        // Test both an out-of-bounds region and an out-of-bounds page_index in region 0, each with
        // a valid primary slot checksum so `read_header` keeps primary and `do_repair` handles it.
        for bad_root in [PageNumber::new(999, 0, 0), PageNumber::new(0, 100_000, 0)] {
            let mut image = unclean_image.clone();
            let primary_slot = usize::from(image[GOD_BYTE_OFFSET] & PRIMARY_BIT != 0);
            let slot_offset = TRANSACTION_0_OFFSET + primary_slot * TRANSACTION_SIZE;
            image[slot_offset + USER_ROOT_OFFSET..slot_offset + USER_ROOT_OFFSET + 8]
                .copy_from_slice(&bad_root.to_le_bytes());
            let valid_slot_checksum = crate::tree_store::page_store::xxh3_checksum(
                &image[slot_offset..slot_offset + SLOT_CHECKSUM_OFFSET],
            );
            image[slot_offset + SLOT_CHECKSUM_OFFSET..slot_offset + TRANSACTION_SIZE]
                .copy_from_slice(&valid_slot_checksum.to_le_bytes());

            let mut db = Database::builder()
                .create_with_backend(SharedMemoryBackend::from_bytes(image))
                .unwrap();
            {
                let read_txn = db.begin_read().unwrap();
                let t = read_txn.open_table(table_def).unwrap();
                assert_eq!(t.get(1).unwrap().unwrap().value(), b"commit1".as_slice());
                assert!(t.get(2).unwrap().is_none());
            }
            // Subsequent writes must succeed, proving CheckedBackend::io_failed was not latched.
            {
                let txn = db.begin_write().unwrap();
                txn.open_table(table_def)
                    .unwrap()
                    .insert(3, b"after_fallback".as_slice())
                    .unwrap();
                txn.commit().unwrap();
            }
            assert!(db.check_integrity().unwrap());
        }
    }
}
