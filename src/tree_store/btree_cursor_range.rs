use crate::tree_store::btree_cursor::{Cursor, Direction, Position};
use crate::tree_store::btree_iters::{EntryGuard, bounds_are_empty, encode_bounds};
use crate::tree_store::page_store::PageHint;
use crate::tree_store::page_store::io::{InlineIo, PageIo, run_sync};
use crate::tree_store::{PageNumber, PageResolver};
use crate::types::{Key, Value};
use crate::{Result, StorageError};
use Bound::{Excluded, Included, Unbounded};
use alloc::vec::Vec;
use core::borrow::Borrow;
use core::cmp::Ordering;
use core::ops::Bound;
use core::ops::RangeBounds;

#[derive(Clone)]
enum Slot<C> {
    Uninitialized,
    Active(C),
    Exhausted,
}

impl<C> Slot<C> {
    fn active(&self) -> Option<&C> {
        match self {
            Slot::Active(cursor) => Some(cursor),
            Slot::Uninitialized | Slot::Exhausted => None,
        }
    }

    fn active_mut(&mut self) -> Option<&mut C> {
        match self {
            Slot::Active(cursor) => Some(cursor),
            Slot::Uninitialized | Slot::Exhausted => None,
        }
    }

    fn is_uninitialized(&self) -> bool {
        matches!(self, Slot::Uninitialized)
    }
}

enum InLeafStep<T> {
    Done(Option<T>),
    NeedsIo,
}

#[derive(Copy, Clone)]
enum Side {
    Front,
    Back,
}

#[derive(Clone)]
pub(crate) struct BtreeCursorRange<K: Key + 'static, V: Value + 'static> {
    root: Option<PageNumber>,
    lower_bound: Bound<Vec<u8>>,
    upper_bound: Bound<Vec<u8>>,
    manager: PageResolver,
    hint: PageHint,
    front: Slot<Cursor<K, V>>,
    back: Slot<Cursor<K, V>>,
    // The ends run on independent cursors and share the termination logic, so the first error
    // latches the whole range. See Cursor::errored.
    errored: bool,
}

impl<K: Key + 'static, V: Value + 'static> BtreeCursorRange<K, V> {
    pub(crate) fn new<'a, T: RangeBounds<KR>, KR: Borrow<K::SelfType<'a>>>(
        query_range: &'_ T,
        table_root: Option<PageNumber>,
        manager: PageResolver,
        hint: PageHint,
    ) -> Result<Self> {
        let (lower_bound, upper_bound) = encode_bounds::<K, KR, T>(query_range);
        Self::from_bounds(lower_bound, upper_bound, table_root, manager, hint)
    }

    pub(crate) fn from_bounds(
        lower_bound: Bound<Vec<u8>>,
        upper_bound: Bound<Vec<u8>>,
        table_root: Option<PageNumber>,
        manager: PageResolver,
        hint: PageHint,
    ) -> Result<Self> {
        if table_root.is_none() || bounds_are_empty::<K>(&lower_bound, &upper_bound) {
            return Ok(Self::empty(manager, hint));
        }

        Ok(Self {
            root: table_root,
            lower_bound,
            upper_bound,
            manager,
            hint,
            front: Slot::Uninitialized,
            back: Slot::Uninitialized,
            errored: false,
        })
    }

    fn empty(manager: PageResolver, hint: PageHint) -> Self {
        Self {
            root: None,
            lower_bound: Unbounded,
            upper_bound: Unbounded,
            manager,
            hint,
            front: Slot::Exhausted,
            back: Slot::Exhausted,
            errored: false,
        }
    }

    fn close(&mut self) {
        self.root = None;
        self.front = Slot::Exhausted;
        self.back = Slot::Exhausted;
    }

    // The slot is only filled once the seek completes, so a cancelled seek leaves it uninitialized
    async fn initialize_side<IO: PageIo>(&mut self, side: Side) -> Result {
        assert!(matches!(self.slot(side), Slot::Uninitialized));
        let root = self.root.expect("range cursor must have a root");
        let mut cursor = Cursor::new(root, self.manager.clone(), self.hint);
        let position = match side {
            Side::Front => match self.lower_bound.as_ref().map(Vec::as_slice) {
                Included(key) => Position::Before(key),
                Excluded(key) => Position::After(key),
                Unbounded => Position::Start,
            },
            Side::Back => match self.upper_bound.as_ref().map(Vec::as_slice) {
                Included(key) => Position::After(key),
                Excluded(key) => Position::Before(key),
                Unbounded => Position::End,
            },
        };
        cursor.seek_to_with::<IO>(position).await?;
        *self.slot_mut(side) = Slot::Active(cursor);
        Ok(())
    }

    async fn prepare<IO: PageIo>(&mut self, side: Side) -> Result<bool> {
        if matches!(self.slot(side), Slot::Uninitialized) {
            self.initialize_side::<IO>(side).await?;
        }
        Ok(self.slot(side).active().is_some())
    }

    fn slot(&self, side: Side) -> &Slot<Cursor<K, V>> {
        match side {
            Side::Front => &self.front,
            Side::Back => &self.back,
        }
    }

    fn slot_mut(&mut self, side: Side) -> &mut Slot<Cursor<K, V>> {
        match side {
            Side::Front => &mut self.front,
            Side::Back => &mut self.back,
        }
    }

    fn opposite_slot(&self, side: Side) -> &Slot<Cursor<K, V>> {
        match side {
            Side::Front => &self.back,
            Side::Back => &self.front,
        }
    }

    fn active_cursor_mut(&mut self, side: Side) -> &mut Cursor<K, V> {
        self.slot_mut(side)
            .active_mut()
            .expect("cursor must be active")
    }

    async fn cursors_have_remaining<IO: PageIo>(&mut self) -> Result<bool> {
        // The gap after one leaf is the same logical position as the gap before
        // the next leaf. Keep the front cursor canonical so path comparison can
        // detect when alternating iteration has consumed the whole range.
        if let (Slot::Active(front), Slot::Active(_)) = (&mut self.front, &self.back) {
            front.normalize_forward_gap_with::<IO>().await?;
        }

        match (&self.front, &self.back) {
            (Slot::Active(front), Slot::Active(back)) => {
                Ok(front.compare_position(back) == Ordering::Less)
            }
            (Slot::Exhausted, _) | (_, Slot::Exhausted) => Ok(false),
            (Slot::Uninitialized, _) | (_, Slot::Uninitialized) => Ok(true),
        }
    }

    async fn advance_cursor<IO: PageIo>(&mut self, side: Side) -> Result<Option<EntryGuard<K, V>>> {
        match side {
            Side::Front => self.active_cursor_mut(side).next_with::<IO>().await,
            Side::Back => self.active_cursor_mut(side).prev_with::<IO>().await,
        }
    }

    fn entry_within_open_bound(&self, entry: &EntryGuard<K, V>, side: Side) -> bool {
        let key = entry.key_bytes();
        match side {
            Side::Front => match self.upper_bound.as_ref().map(Vec::as_slice) {
                Included(bound) => K::compare(key, bound).is_le(),
                Excluded(bound) => K::compare(key, bound).is_lt(),
                Unbounded => true,
            },
            Side::Back => match self.lower_bound.as_ref().map(Vec::as_slice) {
                Included(bound) => K::compare(key, bound).is_ge(),
                Excluded(bound) => K::compare(key, bound).is_gt(),
                Unbounded => true,
            },
        }
    }

    #[cfg(feature = "tokio")]
    pub(crate) async fn next_with<IO: PageIo>(&mut self) -> Option<Result<EntryGuard<K, V>>> {
        self.step_with::<IO>(Side::Front).await
    }

    #[cfg(feature = "tokio")]
    pub(crate) async fn next_back_with<IO: PageIo>(&mut self) -> Option<Result<EntryGuard<K, V>>> {
        self.step_with::<IO>(Side::Back).await
    }

    // Boxes the slow path, which is several hundred bytes of nested futures, so that the futures
    // of the common in-leaf steps stay small
    #[cfg(feature = "tokio")]
    async fn step_with<IO: PageIo>(&mut self, side: Side) -> Option<Result<EntryGuard<K, V>>> {
        if let InLeafStep::Done(result) = self.try_step_in_leaf(side) {
            return result;
        }
        alloc::boxed::Box::pin(self.next_from::<IO>(side)).await
    }

    fn step(&mut self, side: Side) -> Option<Result<EntryGuard<K, V>>> {
        if let InLeafStep::Done(result) = self.try_step_in_leaf(side) {
            return result;
        }
        run_sync(self.next_from::<InlineIo>(side))
    }

    // A step within the current leaf of a positioned cursor needs no I/O, so it is taken without
    // constructing next_from()'s future: futures are moved by copying, and its nested ones are
    // several hundred bytes. Returns NeedsIo, having changed nothing, for a step that next_from()
    // must take. Otherwise its result is the same as next_from()'s.
    fn try_step_in_leaf(&mut self, side: Side) -> InLeafStep<Result<EntryGuard<K, V>>> {
        let direction = match side {
            Side::Front => Direction::Next,
            Side::Back => Direction::Previous,
        };
        if self.errored
            || !self
                .slot(side)
                .active()
                .is_some_and(|cursor| cursor.can_step_in_leaf(direction))
        {
            return InLeafStep::NeedsIo;
        }
        match (&self.front, &self.back) {
            (Slot::Active(front), Slot::Active(back)) => {
                if front.needs_forward_normalization()
                    || front.compare_position(back) != Ordering::Less
                {
                    return InLeafStep::NeedsIo;
                }
            }
            (Slot::Exhausted, _) | (_, Slot::Exhausted) => return InLeafStep::NeedsIo,
            (Slot::Uninitialized, _) | (_, Slot::Uninitialized) => {}
        }
        let entry = self.active_cursor_mut(side).step_in_leaf(direction);
        if self.opposite_slot(side).is_uninitialized()
            && !self.entry_within_open_bound(&entry, side)
        {
            self.close();
            return InLeafStep::Done(None);
        }
        InLeafStep::Done(Some(Ok(entry)))
    }

    async fn next_from<IO: PageIo>(&mut self, side: Side) -> Option<Result<EntryGuard<K, V>>> {
        if self.errored {
            return Some(Err(StorageError::PreviousIo));
        }
        let result = self.next_from_inner::<IO>(side).await;
        if matches!(result, Some(Err(_))) {
            self.errored = true;
        }
        result
    }

    async fn next_from_inner<IO: PageIo>(
        &mut self,
        side: Side,
    ) -> Option<Result<EntryGuard<K, V>>> {
        match self.prepare::<IO>(side).await {
            Ok(true) => {}
            Ok(false) => return None,
            Err(err) => return Some(Err(err)),
        }
        match self.cursors_have_remaining::<IO>().await {
            Ok(true) => {}
            Ok(false) => {
                self.close();
                return None;
            }
            Err(err) => return Some(Err(err)),
        }

        let entry = match self.advance_cursor::<IO>(side).await {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                self.close();
                return None;
            }
            Err(err) => return Some(Err(err)),
        };
        if self.opposite_slot(side).is_uninitialized()
            && !self.entry_within_open_bound(&entry, side)
        {
            self.close();
            return None;
        }
        Some(Ok(entry))
    }
}

impl<K: Key + 'static, V: Value + 'static> Iterator for BtreeCursorRange<K, V> {
    type Item = Result<EntryGuard<K, V>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.step(Side::Front)
    }
}

impl<K: Key + 'static, V: Value + 'static> DoubleEndedIterator for BtreeCursorRange<K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.step(Side::Back)
    }
}
