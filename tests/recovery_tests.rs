//! Targeted tests for the fused single-pass recovery engine, savepoint Merkle deduplication,
//! direct coalesced reads, fsync count reduction, parallel recovery progress/abort, and
//! crash-during-repair consistency.

use redb::{
    BackendError, Database, DatabaseError, MultimapTableDefinition, ReadableDatabase,
    ReadableMultimapTable, ReadableTable, StorageBackend, StorageError, TableDefinition,
};
use std::io::ErrorKind;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

const DATA_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("data");
const LARGE_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("large");
const MULTI_TABLE: MultimapTableDefinition<u64, &[u8]> = MultimapTableDefinition::new("multi");

const GOD_BYTE_OFFSET: usize = 9;
const PRIMARY_BIT: u8 = 1;
const RECOVERY_REQUIRED_BIT: u8 = 2;
const TWO_PHASE_COMMIT_BIT: u8 = 4;
const TRANSACTION_0_OFFSET: usize = 64;
const TRANSACTION_SIZE: usize = 128;
// Offset of user_root PageNumber inside a TransactionHeader slot (see header.rs).
const USER_ROOT_PAGE_IN_SLOT: usize = 8;

#[derive(Clone, Debug, Default)]
struct CountingBackend {
    data: Arc<RwLock<Vec<u8>>>,
    reads: Arc<AtomicU64>,
    bytes_read: Arc<AtomicU64>,
    writes: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
}

impl CountingBackend {
    fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            data: Arc::new(RwLock::new(bytes)),
            reads: Arc::new(AtomicU64::new(0)),
            bytes_read: Arc::new(AtomicU64::new(0)),
            writes: Arc::new(AtomicU64::new(0)),
            syncs: Arc::new(AtomicU64::new(0)),
        }
    }

    fn snapshot(&self) -> Vec<u8> {
        self.data.read().unwrap().clone()
    }

    fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }

    fn bytes_read(&self) -> u64 {
        self.bytes_read.load(Ordering::SeqCst)
    }

    fn writes(&self) -> u64 {
        self.writes.load(Ordering::SeqCst)
    }

    fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::SeqCst)
    }
}

impl StorageBackend for CountingBackend {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.data.read().unwrap().len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.bytes_read
            .fetch_add(out.len() as u64, Ordering::SeqCst);
        let offset = usize::try_from(offset).unwrap();
        let guard = self.data.read().unwrap();
        if offset + out.len() > guard.len() {
            return Err(std::io::Error::from(ErrorKind::UnexpectedEof).into());
        }
        out.copy_from_slice(&guard[offset..offset + out.len()]);
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.data
            .write()
            .unwrap()
            .resize(usize::try_from(len).unwrap(), 0);
        Ok(())
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.syncs.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        let offset = usize::try_from(offset).unwrap();
        let mut guard = self.data.write().unwrap();
        if offset + data.len() > guard.len() {
            guard.resize(offset + data.len(), 0);
        }
        guard[offset..offset + data.len()].copy_from_slice(data);
        Ok(())
    }
}

fn corrupt_first_occurrence(bytes: &mut [u8], needle: &[u8]) -> bool {
    let mut i = 0;
    while i + needle.len() <= bytes.len() {
        if &bytes[i..i + needle.len()] == needle {
            for b in &mut bytes[i..i + needle.len()] {
                *b ^= 0xFF;
            }
            return true;
        }
        i += 1;
    }
    false
}

#[test]
fn unclean_shutdown_recovery_1pc_2pc_fallback_multimap_savepoints_large_values() {
    let backend = CountingBackend::default();
    let large_val = vec![0x5Au8; 600 * 1024]; // > MAX_CHUNK_BYTES (512 KiB)
    let medium_val = vec![0x3Cu8; 12 * 1024]; // order > 0 multi-page

    let (unclean_1pc_image, sp_id, sp_marker) = {
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();

        // Commit 1: baseline with normal table, large values, multimap inline + SubtreeV2
        {
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(DATA_TABLE).unwrap();
                for k in 0..400u64 {
                    let val = [(k as u8).wrapping_mul(7); 256];
                    t.insert(k, val.as_slice()).unwrap();
                }
                let mut l = txn.open_table(LARGE_TABLE).unwrap();
                l.insert("big", large_val.as_slice()).unwrap();
                l.insert("med", medium_val.as_slice()).unwrap();
                let mut m = txn.open_multimap_table(MULTI_TABLE).unwrap();
                // Inline collection
                m.insert(1, b"inline_1".as_slice()).unwrap();
                m.insert(1, b"inline_2".as_slice()).unwrap();
                // Large SubtreeV2 collection
                for j in 0..120u64 {
                    let v = [(j as u8).wrapping_add(11); 128];
                    m.insert(2, v.as_slice()).unwrap();
                }
            }
            txn.commit().unwrap();
        }

        // Persistent savepoint capturing Commit 1
        let sp_id = {
            let txn = db.begin_write().unwrap();
            let id = txn.persistent_savepoint().unwrap();
            txn.commit().unwrap();
            id
        };

        // Commit 2 (default 1PC): update keys and insert a distinct marker
        let marker = vec![0xE1u8; 512];
        {
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(DATA_TABLE).unwrap();
                t.insert(0, marker.as_slice()).unwrap();
                t.insert(999, b"commit2".as_slice()).unwrap();
            }
            txn.commit().unwrap();
        }

        // Snapshot BEFORE drop/close -> simulates unclean shutdown (RECOVERY_REQUIRED set, 1PC)
        let img = backend.snapshot();
        assert_ne!(img[GOD_BYTE_OFFSET] & RECOVERY_REQUIRED_BIT, 0);
        assert_eq!(img[GOD_BYTE_OFFSET] & TWO_PHASE_COMMIT_BIT, 0);
        (img, sp_id, marker)
    };

    // 1. Recover clean 1PC unclean image
    {
        let recovered_backend = CountingBackend::from_bytes(unclean_1pc_image.clone());
        let mut db = Database::builder()
            .create_with_backend(recovered_backend.clone())
            .unwrap();
        assert_eq!(
            recovered_backend.syncs(),
            1,
            "clean 1PC unclean open should perform exactly 1 fsync"
        );
        {
            let read_txn = db.begin_read().unwrap();
            let t = read_txn.open_table(DATA_TABLE).unwrap();
            assert_eq!(t.get(0).unwrap().unwrap().value(), sp_marker.as_slice());
            assert_eq!(t.get(999).unwrap().unwrap().value(), b"commit2".as_slice());
            let l = read_txn.open_table(LARGE_TABLE).unwrap();
            assert_eq!(l.get("big").unwrap().unwrap().value(), large_val.as_slice());
            assert_eq!(
                l.get("med").unwrap().unwrap().value(),
                medium_val.as_slice()
            );
            let m = read_txn.open_multimap_table(MULTI_TABLE).unwrap();
            let inline_vals: Vec<Vec<u8>> = m
                .get(1)
                .unwrap()
                .map(|v| v.unwrap().value().to_vec())
                .collect();
            assert_eq!(
                inline_vals,
                vec![b"inline_1".to_vec(), b"inline_2".to_vec()]
            );
            assert_eq!(m.get(2).unwrap().len(), 120);
        }
        assert!(db.check_integrity().unwrap());

        // Restore persistent savepoint and verify Commit 1 state returns
        let txn = db.begin_write().unwrap();
        let sp = txn.get_persistent_savepoint(sp_id).unwrap();
        drop(txn);
        let mut txn = db.begin_write().unwrap();
        txn.restore_savepoint(&sp).unwrap();
        txn.commit().unwrap();
        let read_txn = db.begin_read().unwrap();
        let t = read_txn.open_table(DATA_TABLE).unwrap();
        assert!(t.get(999).unwrap().is_none());
        assert_eq!(t.get(0).unwrap().unwrap().value(), [0u8; 256].as_slice());
    }

    // 2. Corrupt primary data page on 1PC image -> must fall back to secondary (Commit 1/savepoint)
    {
        let mut corrupted_primary = unclean_1pc_image.clone();
        assert!(corrupt_first_occurrence(&mut corrupted_primary, &sp_marker));
        let fb_backend = CountingBackend::from_bytes(corrupted_primary);
        let mut db = Database::builder()
            .create_with_backend(fb_backend.clone())
            .unwrap();
        assert_eq!(
            fb_backend.syncs(),
            2,
            "1PC primary-corrupted fallback should perform 2 fsyncs (2PC repair commit)"
        );
        {
            let read_txn = db.begin_read().unwrap();
            let t = read_txn.open_table(DATA_TABLE).unwrap();
            assert!(t.get(999).unwrap().is_none());
            assert_eq!(t.get(0).unwrap().unwrap().value(), [0u8; 256].as_slice());
        }
        assert!(db.check_integrity().unwrap());
    }

    // 3. 2PC unclean shutdown: intact recovers, corrupted primary does NOT fall back
    let (unclean_2pc_image, marker_2pc) = {
        let b2 = CountingBackend::default();
        let db = Database::builder().create_with_backend(b2.clone()).unwrap();
        {
            let txn = db.begin_write().unwrap();
            txn.open_table(DATA_TABLE)
                .unwrap()
                .insert(1, b"base".as_slice())
                .unwrap();
            txn.commit().unwrap();
        }
        let marker_2pc = vec![0xD4u8; 512];
        {
            let mut txn = db.begin_write().unwrap();
            txn.set_two_phase_commit(true);
            txn.open_table(DATA_TABLE)
                .unwrap()
                .insert(2, marker_2pc.as_slice())
                .unwrap();
            txn.commit().unwrap();
        }
        let img = b2.snapshot();
        assert_ne!(img[GOD_BYTE_OFFSET] & RECOVERY_REQUIRED_BIT, 0);
        assert_ne!(img[GOD_BYTE_OFFSET] & TWO_PHASE_COMMIT_BIT, 0);
        (img, marker_2pc)
    };

    {
        let mut db = Database::builder()
            .create_with_backend(CountingBackend::from_bytes(unclean_2pc_image.clone()))
            .unwrap();
        let read_txn = db.begin_read().unwrap();
        assert_eq!(
            read_txn
                .open_table(DATA_TABLE)
                .unwrap()
                .get(2)
                .unwrap()
                .unwrap()
                .value(),
            marker_2pc.as_slice()
        );
        drop(read_txn);
        assert!(db.check_integrity().unwrap());
    }
    {
        let mut bad_2pc = unclean_2pc_image;
        assert!(corrupt_first_occurrence(&mut bad_2pc, &marker_2pc));
        let Err(err) =
            Database::builder().create_with_backend(CountingBackend::from_bytes(bad_2pc))
        else {
            panic!("2PC corruption must not fall back to secondary");
        };
        assert!(matches!(
            err,
            DatabaseError::Storage(StorageError::Corrupted(_))
        ));
    }
}

#[test]
fn savepoint_deduplication_reduces_reads_and_catches_savepoint_only_corruption() {
    let backend = CountingBackend::default();
    let sp_only_marker = vec![0xB7u8; 2048];
    let shared_marker = vec![0xA3u8; 2048];

    let unclean_image = {
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();

        // Populate ~1 MiB base dataset
        {
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(DATA_TABLE).unwrap();
                t.insert(0, sp_only_marker.as_slice()).unwrap();
                t.insert(1, shared_marker.as_slice()).unwrap();
                for k in 2..600u64 {
                    let val = [(k % 251) as u8; 1500];
                    t.insert(k, val.as_slice()).unwrap();
                }
            }
            txn.commit().unwrap();
        }

        // Create 6 persistent savepoints with tiny churn between each; delete key 0 after SP 0
        for sp_idx in 0..6u64 {
            {
                let txn = db.begin_write().unwrap();
                txn.persistent_savepoint().unwrap();
                txn.commit().unwrap();
            }
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(DATA_TABLE).unwrap();
                if sp_idx == 0 {
                    t.remove(0).unwrap();
                }
                let updated = [(sp_idx as u8).wrapping_add(1); 1500];
                t.insert(10 + sp_idx, updated.as_slice()).unwrap();
            }
            txn.commit().unwrap();
        }

        backend.snapshot()
    };

    // 1. Unclean open with 6 savepoints: Merkle deduplication keeps bytes read far below 7x DB size
    {
        let file_len = unclean_image.len() as u64;
        let counting = CountingBackend::from_bytes(unclean_image.clone());
        let mut db = Database::builder()
            .create_with_backend(counting.clone())
            .unwrap();
        // Without deduplication, 1 data_root + 6 savepoints would read ~7x live bytes (~7 MiB+).
        // With deduplication, total bytes read stays well under 2x file length.
        assert!(
            counting.bytes_read() < file_len * 2,
            "expected deduplicated bytes_read ({}) < 2 * file_len ({})",
            counting.bytes_read(),
            file_len * 2
        );
        assert!(db.check_integrity().unwrap());
    }

    // 2. Corrupting a page referenced ONLY by a persistent savepoint (deleted from data_root)
    // must still be caught on open.
    {
        let clean_backend = CountingBackend::from_bytes(unclean_image.clone());
        {
            let db = Database::builder()
                .create_with_backend(clean_backend.clone())
                .unwrap();
            drop(db);
        }
        let mut sp_corrupt = clean_backend.snapshot();
        assert!(corrupt_first_occurrence(&mut sp_corrupt, &sp_only_marker));
        let Err(err) = Database::builder()
            .set_check_integrity_on_open(true)
            .create_with_backend(CountingBackend::from_bytes(sp_corrupt))
        else {
            panic!("corrupted savepoint-only page must fail integrity check");
        };
        assert!(matches!(
            err,
            DatabaseError::Storage(StorageError::Corrupted(_))
        ));
    }

    // 3. Corrupting a page shared between data_root and savepoints is caught
    {
        let clean_backend = CountingBackend::from_bytes(unclean_image);
        {
            let db = Database::builder()
                .create_with_backend(clean_backend.clone())
                .unwrap();
            drop(db);
        }
        let mut shared_corrupt = clean_backend.snapshot();
        assert!(corrupt_first_occurrence(
            &mut shared_corrupt,
            &shared_marker
        ));
        let Err(err) = Database::builder()
            .set_check_integrity_on_open(true)
            .create_with_backend(CountingBackend::from_bytes(shared_corrupt))
        else {
            panic!("corrupted shared page must fail integrity check");
        };
        assert!(matches!(
            err,
            DatabaseError::Storage(StorageError::Corrupted(_))
        ));
    }
}

#[test]
fn coalesced_reads_fsync_counts_oob_fallback_and_readonly_zero_writes() {
    let backend = CountingBackend::default();
    let unclean_image = {
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();
        // Two commits so secondary slot has a valid prior state
        {
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(DATA_TABLE).unwrap();
                for k in 0..800u64 {
                    let val = [(k % 199) as u8; 1500];
                    t.insert(k, val.as_slice()).unwrap();
                }
            }
            txn.commit().unwrap();
        }
        {
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(DATA_TABLE).unwrap();
                t.insert(10_000, b"second_commit".as_slice()).unwrap();
            }
            txn.commit().unwrap();
        }
        backend.snapshot()
    };

    let approx_pages = (unclean_image.len() / 4096) as u64;
    assert!(approx_pages > 200);

    // 1. Default 1PC unclean open: 1 sync_data() and heavily coalesced read() calls
    {
        let counting = CountingBackend::from_bytes(unclean_image.clone());
        let db = Database::builder()
            .create_with_backend(counting.clone())
            .unwrap();
        assert_eq!(counting.syncs(), 1);
        assert!(
            counting.reads() < approx_pages / 3,
            "expected coalesced reads ({}) < approx_pages / 3 ({})",
            counting.reads(),
            approx_pages / 3
        );
        drop(db);
    }

    // 2. Corrupted primary slot checksum on 1PC image: falls back to secondary cleanly and
    // subsequent writes succeed.
    {
        let mut bad_slot = unclean_image.clone();
        let primary_slot = usize::from(bad_slot[GOD_BYTE_OFFSET] & PRIMARY_BIT != 0);
        let slot_offset = TRANSACTION_0_OFFSET + primary_slot * TRANSACTION_SIZE;
        let bad_page: u64 = 999u64 << 20; // region = 999, page_index = 0, order = 0
        bad_slot[slot_offset + USER_ROOT_PAGE_IN_SLOT..slot_offset + USER_ROOT_PAGE_IN_SLOT + 8]
            .copy_from_slice(&bad_page.to_le_bytes());

        let counting = CountingBackend::from_bytes(bad_slot);
        let db = Database::builder().create_with_backend(counting).unwrap();
        let txn = db.begin_write().unwrap();
        txn.open_table(DATA_TABLE)
            .unwrap()
            .insert(20_000, b"after_fallback".as_slice())
            .unwrap();
        txn.commit().unwrap();
    }

    // 3. ReadOnlyDatabase with check_integrity_on_open(true): 0 writes, 0 syncs, identical bytes
    {
        let clean_backend = CountingBackend::from_bytes(unclean_image);
        {
            let db = Database::builder()
                .create_with_backend(clean_backend.clone())
                .unwrap();
            drop(db);
        }
        let clean_bytes = clean_backend.snapshot();
        let ro_backend = CountingBackend::from_bytes(clean_bytes.clone());
        let ro_db = Database::builder()
            .set_check_integrity_on_open(true)
            .open_read_only_with_backend(ro_backend.clone())
            .unwrap();
        assert_eq!(ro_backend.writes(), 0);
        assert_eq!(ro_backend.syncs(), 0);
        assert_eq!(ro_backend.snapshot(), clean_bytes);
        let read_txn = ro_db.begin_read().unwrap();
        assert_eq!(
            read_txn
                .open_table(DATA_TABLE)
                .unwrap()
                .get(10_000)
                .unwrap()
                .unwrap()
                .value(),
            b"second_commit".as_slice()
        );
    }
}

#[test]
fn parallel_recovery_progress_monotonic_and_abort_on_large_db() {
    // Build a >2 MiB database (~3 MiB) so parallel workers (>= 1 MiB threshold) execute.
    let backend = CountingBackend::default();
    let unclean_image = {
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut t = txn.open_table(DATA_TABLE).unwrap();
            for k in 0..2000u64 {
                let val = [(k % 251) as u8; 1600];
                t.insert(k, val.as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
        backend.snapshot()
    };
    assert!(
        unclean_image.len() > 2 * 1024 * 1024,
        "test database must exceed 2 MiB, got {} bytes",
        unclean_image.len()
    );

    // 1. Progress values are strictly in [0.0, 1.0) and monotonically non-decreasing
    let progress_log = Arc::new(Mutex::new(Vec::<f64>::new()));
    let log_clone = progress_log.clone();
    {
        let mut db = Database::builder()
            .set_repair_callback(move |session| {
                log_clone.lock().unwrap().push(session.progress());
            })
            .create_with_backend(CountingBackend::from_bytes(unclean_image.clone()))
            .unwrap();
        assert!(db.check_integrity().unwrap());
    }
    let samples = progress_log.lock().unwrap().clone();
    assert!(
        samples.len() >= 2,
        "expected multiple repair callbacks, got {samples:?}"
    );
    for &p in &samples {
        assert!((0.0..1.0).contains(&p), "progress out of [0.0, 1.0): {p}");
    }
    assert!(
        samples.windows(2).all(|w| w[0] <= w[1]),
        "progress not monotonic: {samples:?}"
    );

    // 2. Aborting mid-repair returns RepairAborted and performs 0 writes
    let abort_backend = CountingBackend::from_bytes(unclean_image.clone());
    let calls = Arc::new(AtomicU64::new(0));
    let calls_clone = calls.clone();
    let Err(err) = Database::builder()
        .set_repair_callback(move |session| {
            if calls_clone.fetch_add(1, Ordering::SeqCst) >= 1 {
                session.abort();
            }
        })
        .create_with_backend(abort_backend.clone())
    else {
        panic!("aborted repair must fail");
    };
    assert!(matches!(err, DatabaseError::RepairAborted));
    assert_eq!(abort_backend.writes(), 0);
    assert_eq!(abort_backend.snapshot(), unclean_image);
}

#[derive(Debug, Default)]
struct CrashReplayState {
    live: Vec<u8>,
    durable: Vec<u8>,
    last_header: Vec<u8>,
    syncs: u64,
    freeze_from: Option<u64>,
}

#[derive(Clone, Debug, Default)]
struct CrashReplayBackend {
    state: Arc<Mutex<CrashReplayState>>,
}

impl CrashReplayBackend {
    fn from_image(image: Vec<u8>) -> Self {
        Self {
            state: Arc::new(Mutex::new(CrashReplayState {
                live: image.clone(),
                durable: image,
                last_header: Vec::new(),
                syncs: 0,
                freeze_from: None,
            })),
        }
    }

    fn syncs(&self) -> u64 {
        self.state.lock().unwrap().syncs
    }

    fn freeze_at(&self, sync: u64) {
        self.state.lock().unwrap().freeze_from = Some(sync);
    }

    fn crash_image(&self, overlay_header: bool) -> Vec<u8> {
        let state = self.state.lock().unwrap();
        let mut img = state.durable.clone();
        if overlay_header && !state.last_header.is_empty() && img.len() >= state.last_header.len() {
            img[..state.last_header.len()].copy_from_slice(&state.last_header);
        }
        img
    }
}

impl StorageBackend for CrashReplayBackend {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.state.lock().unwrap().live.len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        let state = self.state.lock().unwrap();
        let offset = usize::try_from(offset).unwrap();
        if offset + out.len() > state.live.len() {
            return Err(std::io::Error::from(ErrorKind::UnexpectedEof).into());
        }
        out.copy_from_slice(&state.live[offset..offset + out.len()]);
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.state
            .lock()
            .unwrap()
            .live
            .resize(usize::try_from(len).unwrap(), 0);
        Ok(())
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        let mut state = self.state.lock().unwrap();
        state.syncs += 1;
        if state.freeze_from.is_none_or(|f| state.syncs < f) {
            state.durable = state.live.clone();
        }
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        let mut state = self.state.lock().unwrap();
        let offset = usize::try_from(offset).unwrap();
        if offset + data.len() > state.live.len() {
            state.live.resize(offset + data.len(), 0);
        }
        state.live[offset..offset + data.len()].copy_from_slice(data);
        if offset == 0 && state.freeze_from.is_none_or(|f| state.syncs < f) {
            state.last_header = data.to_vec();
        }
        Ok(())
    }
}

#[test]
fn crash_at_every_sync_point_during_repair_is_recoverable() {
    let base_backend = CountingBackend::default();
    let marker = vec![0x7Du8; 512];
    let unclean_image = {
        let db = Database::builder()
            .create_with_backend(base_backend.clone())
            .unwrap();
        {
            let txn = db.begin_write().unwrap();
            txn.open_table(DATA_TABLE)
                .unwrap()
                .insert(1, b"committed_v1".as_slice())
                .unwrap();
            txn.commit().unwrap();
        }
        {
            let txn = db.begin_write().unwrap();
            txn.open_table(DATA_TABLE)
                .unwrap()
                .insert(2, marker.as_slice())
                .unwrap();
            txn.commit().unwrap();
        }
        base_backend.snapshot()
    };

    // Test both: (a) clean-primary 1PC unclean open, and (b) primary-corrupted 1PC fallback open
    let mut fallback_image = unclean_image.clone();
    assert!(corrupt_first_occurrence(&mut fallback_image, &marker));

    for (label, start_image) in [
        ("clean_1pc", unclean_image),
        ("fallback_1pc", fallback_image),
    ] {
        let probe = CrashReplayBackend::from_image(start_image.clone());
        let open_syncs = {
            let db = Database::builder()
                .create_with_backend(probe.clone())
                .unwrap();
            let s = probe.syncs();
            drop(db);
            s
        };
        assert!(open_syncs >= 1, "{label}: expected at least 1 sync");

        for freeze_sync in 1..=open_syncs {
            for overlay_header in [false, true] {
                let replay = CrashReplayBackend::from_image(start_image.clone());
                replay.freeze_at(freeze_sync);
                let crashed = {
                    let db = Database::builder()
                        .create_with_backend(replay.clone())
                        .unwrap();
                    let img = replay.crash_image(overlay_header);
                    drop(db);
                    img
                };
                let mut recovered = Database::builder()
                    .create_with_backend(CountingBackend::from_bytes(crashed))
                    .unwrap_or_else(|e| {
                        panic!(
                            "{label} freeze={freeze_sync} overlay={overlay_header} failed: {e:?}"
                        )
                    });
                {
                    let read_txn = recovered.begin_read().unwrap();
                    let t = read_txn.open_table(DATA_TABLE).unwrap();
                    assert_eq!(
                        t.get(1).unwrap().unwrap().value(),
                        b"committed_v1".as_slice()
                    );
                }
                assert!(recovered.check_integrity().unwrap());
            }
        }
    }
}

#[test]
fn unclean_exclusive_quick_repair_and_never_committed_open_syncs_once() {
    // 1. Unclean ExclusiveWriter quick-repair (2PC + allocator state table) open must perform 1 sync.
    let quick_repair_image = {
        let backend = CountingBackend::default();
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();
        {
            let mut txn = db.begin_write().unwrap();
            txn.set_quick_repair(true);
            txn.open_table(DATA_TABLE)
                .unwrap()
                .insert(42, b"quick_repair_val".as_slice())
                .unwrap();
            txn.commit().unwrap();
        }
        // Snapshot before drop -> simulates killed ExclusiveWriter with RECOVERY_REQUIRED + 2PC set.
        let img = backend.snapshot();
        assert_ne!(img[GOD_BYTE_OFFSET] & RECOVERY_REQUIRED_BIT, 0);
        assert_ne!(img[GOD_BYTE_OFFSET] & TWO_PHASE_COMMIT_BIT, 0);
        img
    };

    {
        let counting = CountingBackend::from_bytes(quick_repair_image);
        let mut db = Database::builder()
            .create_with_backend(counting.clone())
            .unwrap();
        assert_eq!(
            counting.syncs(),
            1,
            "unclean ExclusiveWriter quick-repair open must perform 1 sync_data()"
        );
        {
            let read_txn = db.begin_read().unwrap();
            assert_eq!(
                read_txn
                    .open_table(DATA_TABLE)
                    .unwrap()
                    .get(42)
                    .unwrap()
                    .unwrap()
                    .value(),
                b"quick_repair_val".as_slice()
            );
        }
        assert!(db.check_integrity().unwrap());
    }

    // 2. Unclean ExclusiveWriter never-committed open must also perform 1 sync.
    let never_committed_image = {
        let backend = CountingBackend::default();
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();
        let img = backend.snapshot();
        assert_ne!(img[GOD_BYTE_OFFSET] & RECOVERY_REQUIRED_BIT, 0);
        drop(db);
        img
    };

    {
        let counting = CountingBackend::from_bytes(never_committed_image);
        let mut db = Database::builder()
            .create_with_backend(counting.clone())
            .unwrap();
        assert_eq!(
            counting.syncs(),
            1,
            "unclean ExclusiveWriter never-committed open must perform 1 sync_data()"
        );
        assert!(db.check_integrity().unwrap());
    }
}
