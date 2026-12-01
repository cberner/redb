use core::hint::black_box;

const CACHE_LINE: usize = 64;

// The most bytes to ask for at once: about as many cache lines as a CPU fetches concurrently
pub(crate) const PREFETCH_BYTES: usize = 10 * CACHE_LINE;

// Reads a byte of every cache line of `bytes[start..end]`, to have the CPU load them together.
//
// A lookup in a page that is not in the CPU cache reads its header, then its offsets, then a key
// for each step of its binary search: a chain of cache misses, each waiting on the one before,
// because where the next read lands depends on the previous one. The reads here do not depend on
// each other, so their misses overlap, and the lookup that follows finds the memory cached.
//
// These are ordinary reads rather than prefetch instructions, which Rust only exposes as unsafe
// functions. Unlike a prefetch, a read has to complete, so this is only worth doing for memory
// that is about to be used.
#[inline]
pub(crate) fn prefetch(bytes: &[u8], start: usize, end: usize) {
    let Some(region) = bytes.get(start..end.min(bytes.len())) else {
        return;
    };
    let mut sum = 0u8;
    for line in region.chunks(CACHE_LINE) {
        sum = sum.wrapping_add(line[0]);
    }
    // The stride starts mid-line, so it can step over the line that holds the last byte
    if let Some(last) = region.last() {
        sum = sum.wrapping_add(*last);
    }
    // Keeps the reads from being optimized away
    black_box(sum);
}

#[cfg(test)]
mod test {
    use super::prefetch;

    #[test]
    fn out_of_range_requests_are_ignored() {
        let bytes = [1u8; 200];
        prefetch(&bytes, 0, 200);
        prefetch(&bytes, 10, 1000);
        prefetch(&bytes, 150, 100);
        prefetch(&bytes, 200, 200);
        prefetch(&bytes, 500, 600);
        prefetch(&[], 0, 64);
    }
}
