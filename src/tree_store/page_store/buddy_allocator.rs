use crate::tree_store::page_store::bitmap::{BtreeBitmap, read_u32};
use crate::tree_store::page_store::page_manager::MAX_MAX_PAGE_ORDER;
use alloc::vec;
use alloc::vec::Vec;
use core::cmp::min;
use core::mem::size_of;

const MAX_ORDER_OFFSET: usize = 0;
const PADDING: usize = 3;
const NUM_PAGES_OFFSET: usize = MAX_ORDER_OFFSET + size_of::<u8>() + PADDING;
const FREE_END_OFFSETS: usize = NUM_PAGES_OFFSET + size_of::<u32>();

fn calculate_usable_order(pages: u32) -> u8 {
    let max_order = (32 - pages.leading_zeros() - 1).try_into().unwrap();
    min(MAX_MAX_PAGE_ORDER, max_order)
}

fn next_higher_order(page_number: u32) -> u32 {
    page_number / 2
}

fn buddy_page(page_number: u32) -> u32 {
    page_number ^ 1
}

#[inline]
fn mask_trailing_bits_one(words: &mut [u64], len: u32) {
    let rem = len % 64;
    if rem != 0
        && let Some(last) = words.last_mut()
    {
        *last |= u64::MAX << rem;
    }
}

#[inline]
fn compact_even_bits(mut x: u64) -> u32 {
    x &= 0x5555_5555_5555_5555;
    x = (x | (x >> 1)) & 0x3333_3333_3333_3333;
    x = (x | (x >> 2)) & 0x0F0F_0F0F_0F0F_0F0F;
    x = (x | (x >> 4)) & 0x00FF_00FF_00FF_00FF;
    x = (x | (x >> 8)) & 0x0000_FFFF_0000_FFFF;
    x = (x | (x >> 16)) & 0x0000_0000_FFFF_FFFF;
    u32::try_from(x).unwrap()
}

// Given an occupancy word (`1 = allocated or padding`, `0 = free`), computes:
// - the free-bitmap word at this order (`0 = free at this exact order`, `1 = allocated/merged/padding`),
// - the compacted 32-bit occupancy word for `order + 1` (`1 = at least one child occupied`).
#[inline]
fn split_and_merge_word(w: u64) -> (u64, u32) {
    const EVEN_MASK: u64 = 0x5555_5555_5555_5555;
    let pair_occ_even = (w & EVEN_MASK) | ((w >> 1) & EVEN_MASK);
    // Where both buddies are 0 (free), they merge into order+1, so both become 1 at this order.
    // Because padding bits >= len are 1, a trailing odd free bit pairs with 1 and stays 0.
    let both_free_even = (!pair_occ_even) & EVEN_MASK;
    let free_word = w | both_free_even | (both_free_even << 1);
    (free_word, compact_even_bits(pair_occ_even))
}

// Handles allocation of dynamically sized pages, supports pages of up to page_size * 2^max_order bytes
//
// Pages are marked free at only a single order, and it must always be the largest order
pub(crate) struct BuddyAllocator {
    free: Vec<BtreeBitmap>,
    len: u32,
    max_order: u8,
}

impl BuddyAllocator {
    pub(crate) fn new(num_pages: u32, max_page_capacity: u32) -> Self {
        let max_order = calculate_usable_order(max_page_capacity);

        let mut capacity_for_order = max_page_capacity;
        let mut pages_for_order = num_pages;
        let mut free = vec![];
        for _ in 0..=max_order {
            // Lazily size each bitmap for the actual current pages, but pad the tree
            // height so resize() can grow to the full region capacity without needing
            // to insert new tree levels.
            free.push(BtreeBitmap::new_padded(
                pages_for_order,
                pages_for_order,
                capacity_for_order,
            ));

            pages_for_order = next_higher_order(pages_for_order);
            capacity_for_order = next_higher_order(capacity_for_order);
        }

        // Mark the available pages, starting with the highest order
        let mut accounted_pages = 0;
        for order in (0..=max_order).rev() {
            let order_size = 2u32.pow(order.into());
            while accounted_pages + order_size <= num_pages {
                let page = accounted_pages / order_size;
                free[order as usize].clear(page);
                accounted_pages += order_size;
            }
        }
        assert_eq!(accounted_pages, num_pages);

        Self {
            free,
            len: num_pages,
            max_order,
        }
    }

    // Builds a BuddyAllocator directly from an order-0 occupancy bitset (`1 = allocated`,
    // `0 = free`), producing the exact same internal bitmaps as `Self::new` followed by
    // `record_alloc` for each occupied page.
    pub(crate) fn from_occupied_bitmap(
        mut occupied: Vec<u64>,
        num_pages: u32,
        max_page_capacity: u32,
    ) -> Self {
        assert_eq!(occupied.len(), num_pages.div_ceil(64) as usize);
        let max_order = calculate_usable_order(max_page_capacity);
        let mut free = Vec::with_capacity(usize::from(max_order) + 1);
        let mut len_o = num_pages;
        let mut cap_o = max_page_capacity;

        for order in 0..=max_order {
            if len_o == 0 {
                free.push(BtreeBitmap::from_leaf_words(0, Vec::new(), cap_o));
                occupied.clear();
            } else {
                mask_trailing_bits_one(&mut occupied, len_o);
                if order == max_order {
                    free.push(BtreeBitmap::from_leaf_words(
                        len_o,
                        core::mem::take(&mut occupied),
                        cap_o,
                    ));
                } else {
                    let len_next = next_higher_order(len_o);
                    let next_words_len = len_next.div_ceil(64) as usize;
                    let mut next_occ = Vec::with_capacity(next_words_len);
                    let mut free_words = Vec::with_capacity(occupied.len());
                    let mut iter = occupied.iter().copied();
                    while let Some(w0) = iter.next() {
                        let (f0, lo32) = split_and_merge_word(w0);
                        free_words.push(f0);
                        if let Some(w1) = iter.next() {
                            let (f1, hi32) = split_and_merge_word(w1);
                            free_words.push(f1);
                            if next_occ.len() < next_words_len {
                                next_occ.push(u64::from(lo32) | (u64::from(hi32) << 32));
                            }
                        } else if next_occ.len() < next_words_len {
                            next_occ.push(u64::from(lo32) | (u64::from(u32::MAX) << 32));
                        }
                    }
                    debug_assert_eq!(next_occ.len(), next_words_len);
                    free.push(BtreeBitmap::from_leaf_words(len_o, free_words, cap_o));
                    occupied = next_occ;
                }
            }
            len_o = next_higher_order(len_o);
            cap_o = next_higher_order(cap_o);
        }

        let result = Self {
            free,
            len: num_pages,
            max_order,
        };
        result.debug_check_consistency();
        result
    }

    pub(crate) fn xxh3_hash(&self) -> u128 {
        let mut result = 0;
        for x in &self.free {
            result ^= x.xxh3_hash();
        }

        result
    }

    // Data structure format:
    // max_order: u8
    // padding: 3 bytes
    // num_pages: u32
    // free_ends: array of u32, with ending offset for BtreeBitmap structure for the given order
    // ... BtreeBitmap structures
    pub(crate) fn to_vec(&self) -> Vec<u8> {
        let serialized: Vec<Vec<u8>> = self.free.iter().map(BtreeBitmap::to_vec).collect();

        let header_bytes = 1 + 3 + size_of::<u32>();
        let offsets_bytes = (self.max_order as usize + 1) * size_of::<u32>();
        let data_bytes: usize = serialized.iter().map(Vec::len).sum();

        let mut result = Vec::with_capacity(header_bytes + offsets_bytes + data_bytes);
        result.push(self.max_order);
        result.extend([0u8; 3]);
        result.extend(self.len.to_le_bytes());

        let mut data_offset = header_bytes + offsets_bytes;
        for bitmap in &serialized {
            data_offset += bitmap.len();
            let offset_u32: u32 = data_offset.try_into().unwrap();
            result.extend(offset_u32.to_le_bytes());
        }
        for bitmap in &serialized {
            result.extend_from_slice(bitmap);
        }

        result
    }

    pub(crate) fn from_bytes(data: &[u8]) -> Option<Self> {
        let max_order = *data.get(MAX_ORDER_OFFSET)?;
        let num_pages = read_u32(data, NUM_PAGES_OFFSET)?;
        if max_order > MAX_MAX_PAGE_ORDER || num_pages == 0 {
            return None;
        }

        let mut metadata = FREE_END_OFFSETS;
        let mut data_start = FREE_END_OFFSETS + (max_order as usize + 1) * size_of::<u32>();

        // Each order must have the length new() gives it
        let mut pages_for_order = num_pages;
        let mut free = vec![];
        for _ in 0..=max_order {
            let data_end = read_u32(data, metadata)? as usize;
            let bitmap = BtreeBitmap::from_bytes(data.get(data_start..data_end)?)?;
            if bitmap.len() != pages_for_order {
                return None;
            }
            free.push(bitmap);
            pages_for_order = next_higher_order(pages_for_order);
            data_start = data_end;
            metadata += size_of::<u32>();
        }

        Some(Self {
            free,
            len: num_pages,
            max_order,
        })
    }

    #[inline]
    pub(crate) fn highest_free_order(&self) -> Option<u8> {
        (0..=self.max_order)
            .rev()
            .find(|order| self.get_order_free(*order).has_unset())
    }

    pub(crate) fn count_allocated_pages(&self) -> u32 {
        self.len() - self.count_free_pages()
    }

    pub(crate) fn count_free_pages(&self) -> u32 {
        let mut pages = 0;
        for order in 0..=self.max_order {
            pages += self.get_order_free(order).count_unset() * 2u32.pow(order.into());
        }
        pages
    }

    pub(crate) fn get_max_order(&self) -> u8 {
        self.max_order
    }

    fn find_free_order(&self, mut page: u32) -> Option<u8> {
        for order in 0..=self.max_order {
            if page < self.get_order_free(order).len() && !self.get_order_free(order).get(page) {
                return Some(order);
            }
            page = next_higher_order(page);
        }
        None
    }

    pub(crate) fn trailing_free_pages(&self) -> u32 {
        let mut free_pages = 0;
        let mut next_page = self.len() - 1;
        while let Some(order) = self.find_free_order(next_page) {
            let order_size = 2u32.pow(order.into());
            free_pages += order_size;
            if order_size > next_page {
                break;
            }
            next_page -= order_size;
        }

        free_pages
    }

    pub(crate) fn len(&self) -> u32 {
        self.len
    }

    pub(crate) fn resize(&mut self, new_size: u32) {
        self.debug_check_consistency();
        if new_size > self.len() {
            let mut processed_pages = self.len();
            let mut pages_for_order = new_size;
            for order in &mut self.free {
                order.resize(pages_for_order, true);
                pages_for_order = next_higher_order(pages_for_order);
            }
            // Align to the highest order possible
            while processed_pages < new_size {
                let order: u8 = processed_pages.trailing_zeros().try_into().unwrap();
                let order_size = 2u32.pow(order.into());
                let page = processed_pages / order_size;
                debug_assert_eq!(processed_pages % order_size, 0);
                if order >= self.max_order || processed_pages + order_size > new_size {
                    break;
                }
                self.free_inner(page, order);
                processed_pages += order_size;
            }
            // Allocate the remaining space, at the highest order
            for order in (0..=self.max_order).rev() {
                let order_size = 2u32.pow(order.into());
                while processed_pages + order_size <= new_size {
                    let page = processed_pages / order_size;
                    self.free_inner(page, order);
                    processed_pages += order_size;
                }
            }
            assert_eq!(processed_pages, new_size);
        } else {
            let mut processed_pages = new_size;
            // Align to the highest order possible
            while processed_pages < self.len() {
                let order: u8 = processed_pages.trailing_zeros().try_into().unwrap();
                if order >= self.max_order {
                    break;
                }
                let order_size = 2u32.pow(order.into());
                let page = processed_pages / order_size;
                debug_assert_eq!(processed_pages % order_size, 0);
                if processed_pages + order_size > self.len() {
                    break;
                }
                assert!(self.record_alloc_inner(page, order));
                processed_pages += order_size;
            }
            // Allocate the remaining space, at the highest order
            for order in (0..=self.max_order).rev() {
                let order_size = 2u32.pow(order.into());
                while processed_pages + order_size <= self.len() {
                    let page = processed_pages / order_size;
                    assert!(self.record_alloc_inner(page, order));
                    processed_pages += order_size;
                }
            }
            assert_eq!(processed_pages, self.len());
            let mut pages_for_order = new_size;
            for order in &mut self.free {
                order.resize(pages_for_order, true);
                pages_for_order = next_higher_order(pages_for_order);
            }
        }
        self.len = new_size;
        self.debug_check_consistency();
    }

    #[allow(unused_variables)]
    fn debug_check_consistency(&self) {
        // Don't enable when fuzzing, because this is kind of expensive
        #[cfg(all(debug_assertions, not(fuzzing)))]
        {
            let mut processed = 0;
            // Ensure that no page is free at multiple orders
            while processed < self.len() {
                let mut found = false;
                let mut page = processed;
                for order in 0..=self.max_order {
                    let allocator = &self.free[order as usize];
                    if allocator.len() <= page {
                        break;
                    }
                    if !allocator.get(page) {
                        assert!(!found);
                        found = true;
                    }
                    page = next_higher_order(page);
                }
                processed += 1;
            }

            // Ensure that all buddy pages are merged, except at the highest order
            for order in (0..self.max_order).rev() {
                let order_len = self.len() / (2u32.pow(order.into()));
                let allocator = &self.free[order as usize];
                for page in 0..order_len {
                    if !allocator.get(page) {
                        let buddy = buddy_page(page);
                        if buddy < allocator.len() {
                            let buddy_allocated = allocator.get(buddy);
                            assert!(buddy_allocated, "order={order} page={page} buddy={buddy}",);
                        }
                    }
                }
            }
        }
    }

    // Allocates a page of the given order at the lowest index possible. Will split a higher order page,
    // to get one of lower index
    pub(crate) fn alloc_lowest(&mut self, order: u8) -> Option<u32> {
        // Lowest index at the requested order
        let mut best_index_at_order = self.alloc_inner(order)?;
        // Best (index, order) found
        let mut best = (best_index_at_order, order);

        // Find the lowest index at which we can fill this allocation, across all orders
        let mut multiplier = 2;
        for i in (order + 1)..=self.max_order {
            if let Some(index) = self.alloc_inner(i) {
                let index_at_order = index * multiplier;
                if index_at_order < best_index_at_order {
                    self.free_inner(best.0, best.1);
                    best_index_at_order = index_at_order;
                    best = (index, i);
                } else {
                    self.free_inner(index, i);
                }
            }
            multiplier *= 2;
        }

        // Split the page, until we get to the requested order
        while best.1 > order {
            let (best_index, best_order) = best;
            let (free1, free2) = (best_index * 2, best_index * 2 + 1);
            let allocator = self.get_order_free_mut(best_order - 1);
            debug_assert!(allocator.get(free1));
            debug_assert!(allocator.get(free2));
            allocator.clear(free2);
            best = (free1, best_order - 1);
        }
        assert_eq!(best.0, best_index_at_order);

        Some(best.0)
    }

    pub(crate) fn alloc(&mut self, order: u8) -> Option<u32> {
        self.alloc_inner(order)
    }

    pub(crate) fn alloc_inner(&mut self, order: u8) -> Option<u32> {
        if order > self.max_order {
            return None;
        }
        let allocator = self.get_order_free_mut(order);
        if let Some(x) = allocator.alloc() {
            Some(x)
        } else {
            // Try to allocate a higher order page and split it
            let upper_page = self.alloc_inner(order + 1)?;
            let (free1, free2) = (upper_page * 2, upper_page * 2 + 1);
            let allocator = self.get_order_free_mut(order);
            debug_assert!(allocator.get(free1));
            debug_assert!(allocator.get(free2));
            allocator.clear(free2);

            Some(free1)
        }
    }

    // `page_number` must be free. Returns false if it cannot be marked allocated: the order is too
    // large for this region, the page is out of range, or the space is already in use. Rebuilding
    // the allocator state feeds this page numbers read from the file, where any of the three means
    // the file is corrupt; the callers that compute page numbers themselves assert instead.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn record_alloc(&mut self, page_number: u32, order: u8) -> bool {
        // Split parent pages as necessary, and update the free index
        self.record_alloc_inner(page_number, order)
    }

    #[must_use]
    pub(crate) fn record_alloc_inner(&mut self, page_number: u32, order: u8) -> bool {
        // Marking a page that is already allocated walks up the orders looking for a free parent to
        // split, so running off the top is how a duplicate or overlapping page number shows up
        if order > self.max_order {
            return false;
        }
        let allocator = self.get_order_free_mut(order);
        if page_number >= allocator.len() {
            return false;
        }
        if allocator.get(page_number) {
            // Need to split parent page
            let upper_page = next_higher_order(page_number);
            if !self.record_alloc_inner(upper_page, order + 1) {
                return false;
            }
            let allocator = self.get_order_free_mut(order);

            let (free1, free2) = (upper_page * 2, upper_page * 2 + 1);
            debug_assert!(free1 == page_number || free2 == page_number);
            if free1 == page_number {
                allocator.clear(free2);
            } else {
                allocator.clear(free1);
            }
        } else {
            allocator.set(page_number);
        }

        true
    }

    /// data must have been initialized by `Self::init_new()`
    ///
    /// Returns the order of the resulting free block, which is `>= order` when buddies merge.
    pub(crate) fn free(&mut self, page_number: u32, order: u8) -> u8 {
        debug_assert!(self.get_order_free_mut(order).get(page_number));

        // Update the free index and merge free pages
        self.free_inner(page_number, order)
    }

    // Returns the order of the resulting free block, i.e. the order at which merging stopped.
    pub(crate) fn free_inner(&mut self, page_number: u32, order: u8) -> u8 {
        if order == self.max_order {
            let allocator = self.get_order_free_mut(order);
            allocator.clear(page_number);
            return order;
        }

        let allocator = self.get_order_free_mut(order);
        let buddy = buddy_page(page_number);
        if buddy >= allocator.len() || allocator.get(buddy) {
            allocator.clear(page_number);
            order
        } else {
            // Merge into higher order page
            allocator.set(buddy);
            self.free_inner(next_higher_order(page_number), order + 1)
        }
    }

    fn get_order_free_mut(&mut self, order: u8) -> &mut BtreeBitmap {
        &mut self.free[order as usize]
    }

    fn get_order_free(&self, order: u8) -> &BtreeBitmap {
        &self.free[order as usize]
    }
}

#[cfg(test)]
mod test {
    use crate::tree_store::page_store::buddy_allocator::BuddyAllocator;

    #[test]
    fn record_alloc_buddy() {
        let num_pages = 256;
        let mut allocator = BuddyAllocator::new(num_pages, num_pages);
        assert_eq!(allocator.count_allocated_pages(), 0);

        for page in 0..num_pages {
            assert!(allocator.record_alloc(page, 0));
        }
        assert_eq!(allocator.count_allocated_pages(), num_pages);

        assert!(allocator.alloc(0).is_none());

        for page in 0..num_pages {
            allocator.free(page, 0);
        }
        assert_eq!(allocator.count_allocated_pages(), 0);
    }

    #[test]
    fn buddy_merge() {
        let num_pages = 256;
        let mut allocator = BuddyAllocator::new(num_pages, num_pages);
        assert_eq!(allocator.count_allocated_pages(), 0);

        for _ in 0..num_pages {
            allocator.alloc(0).unwrap();
        }
        for page in 0..num_pages {
            allocator.free(page, 0);
        }
        assert_eq!(allocator.count_allocated_pages(), 0);

        // Test that everything got merged back together, so that we fill order 7 allocations
        for _ in 0..(num_pages / 2u32.pow(7)) {
            allocator.alloc(7).unwrap();
        }
    }

    #[test]
    fn alloc_large() {
        let num_pages = 256;
        let max_order = 7;
        let mut allocator = BuddyAllocator::new(num_pages, num_pages);
        assert_eq!(allocator.count_allocated_pages(), 0);

        let mut allocated = vec![];
        for order in 0..=max_order {
            allocated.push((allocator.alloc(order).unwrap(), order));
        }
        assert_eq!(allocator.count_allocated_pages(), num_pages - 1);

        for order in 1..=max_order {
            assert!(allocator.alloc(order).is_none());
        }

        for (page, order) in allocated {
            allocator.free(page, order);
        }
        assert_eq!(allocator.count_allocated_pages(), 0);
    }

    #[test]
    fn serialized_size() {
        // Check that serialized size is as expected for a full region
        let max_region_pages = 1024 * 1024;
        let allocator = BuddyAllocator::new(max_region_pages, max_region_pages);
        let max_region_pages = u64::from(max_region_pages);
        // 2x because that's the integral of 1/2^x to account for all the 21 orders
        let allocated_state_bits = 2 * max_region_pages;
        // + u32 * 21 because of the length field
        let allocated_state_bytes = allocated_state_bits / 8 + 4 * 21;

        // Add 2/64 to account for the intermediate index of the bitmap tree
        let free_state_bits = allocated_state_bits + allocated_state_bits * 2 / 64;
        // Add u32s to account for the stored offsets. Might be a bit of an over estimate
        let free_state_bytes = free_state_bits / 8 + 4 * 21 * 3 + 21 * 4;
        // BuddyAllocator overhead
        let buddy_state_bytes = free_state_bytes + allocated_state_bytes + 21 * 2 * 4 + 8;

        assert!((allocator.to_vec().len() as u64) <= buddy_state_bytes);
    }

    #[test]
    fn from_occupied_bitmap_matches_record_alloc() {
        use rand::rngs::StdRng;
        use rand::{RngExt, SeedableRng};

        let mut rng = StdRng::seed_from_u64(0xB0DD_1E57_9876_5432);
        let configs = [
            (1u32, 1u32),
            (1, 64),
            (2, 64),
            (3, 64),
            (7, 64),
            (10, 1024),
            (63, 64),
            (64, 64),
            (65, 128),
            (127, 256),
            (128, 256),
            (129, 256),
            (255, 1024),
            (256, 1024),
            (257, 1024),
            (513, 4096),
            (4095, 1_048_576),
            (4096, 1_048_576),
            (4097, 1_048_576),
        ];

        for (num_pages, max_cap) in configs {
            for mode in 0..5 {
                let mut reference = BuddyAllocator::new(num_pages, max_cap);
                let mut occupied = alloc::vec![0u64; num_pages.div_ceil(64) as usize];

                let mark_range = |start: u32, order: u8, occ: &mut [u64]| {
                    let count = 1u32 << order;
                    for p in start..(start + count) {
                        occ[(p / 64) as usize] |= 1u64 << (p % 64);
                    }
                };

                match mode {
                    0 => {
                        // Completely empty (all free)
                    }
                    1 => {
                        // Completely full
                        for p in 0..num_pages {
                            assert!(reference.record_alloc(p, 0));
                            mark_range(p, 0, &mut occupied);
                        }
                    }
                    2 => {
                        // Alternating order-0 allocations
                        for p in (0..num_pages).step_by(2) {
                            assert!(reference.record_alloc(p, 0));
                            mark_range(p, 0, &mut occupied);
                        }
                    }
                    3 => {
                        // Only last page allocated
                        assert!(reference.record_alloc(num_pages - 1, 0));
                        mark_range(num_pages - 1, 0, &mut occupied);
                    }
                    _ => {
                        // Random mix of multi-order allocations
                        let max_order = reference.get_max_order().min(8);
                        let attempts = (num_pages / 2).clamp(4, 512);
                        for _ in 0..attempts {
                            let order = rng.random_range(0..=max_order);
                            let slots = num_pages >> order;
                            if slots == 0 {
                                continue;
                            }
                            let idx = rng.random_range(0..slots);
                            let start = idx << order;
                            let count = 1u32 << order;
                            let conflict = (start..(start + count))
                                .any(|p| (occupied[(p / 64) as usize] & (1u64 << (p % 64))) != 0);
                            if !conflict {
                                assert!(reference.record_alloc(idx, order));
                                mark_range(start, order, &mut occupied);
                            }
                        }
                    }
                }

                let bulk = BuddyAllocator::from_occupied_bitmap(occupied, num_pages, max_cap);
                assert_eq!(
                    bulk.to_vec(),
                    reference.to_vec(),
                    "num_pages={num_pages} max_cap={max_cap} mode={mode}"
                );
                assert_eq!(bulk.xxh3_hash(), reference.xxh3_hash());
                assert_eq!(bulk.count_free_pages(), reference.count_free_pages());
                assert_eq!(bulk.trailing_free_pages(), reference.trailing_free_pages());
                assert_eq!(bulk.highest_free_order(), reference.highest_free_order());
            }
        }
    }
}
