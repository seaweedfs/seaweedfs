//! CompactMap: memory-efficient in-memory map of NeedleId -> (Offset, Size).
//!
//! Port of Go's CompactMap from weed/storage/needle_map/compact_map.go.
//! Uses segmented sorted arrays with compressed keys (u16 instead of u64)
//! to achieve ~10 bytes per entry instead of ~40-48 bytes with HashMap.
//!
//! NeedleId is split into: chunk = id / SEGMENT_CHUNK_SIZE, compact_key = id % SEGMENT_CHUNK_SIZE.
//! Each segment stores up to SEGMENT_CHUNK_SIZE entries in a Vec holding two sorted runs,
//! searched via binary search: in-order inserts append to the main run, other inserts go to a
//! tail of at most SEGMENT_TAIL_SIZE entries that is merged into the main run when full.

use std::collections::HashMap;

use super::NeedleValue;
use crate::storage::types::*;

/// Maximum entries per segment. Must be <= u16::MAX (65535).
const SEGMENT_CHUNK_SIZE: u64 = 50_000;

const SEGMENT_TAIL_SIZE: usize = 256;

/// Compact key: only the low bits of NeedleId within a segment.
type CompactKey = u16;

/// Segment chunk identifier: NeedleId / SEGMENT_CHUNK_SIZE.
type Chunk = u64;

/// Compact entry: 10 bytes (2 + 4 + 4) vs 16 bytes for full NeedleId + NeedleValue.
#[derive(Clone, Copy)]
struct CompactEntry {
    key: CompactKey,           // 2 bytes
    offset: [u8; OFFSET_SIZE], // 4 bytes
    size: Size,                // 4 bytes
}

impl CompactEntry {
    fn to_needle_value(self) -> NeedleValue {
        NeedleValue {
            offset: Offset::from_bytes(&self.offset),
            size: self.size,
        }
    }
}

/// Compact entries for a given chunk: `list[..sorted]` and `list[sorted..]` are each sorted.
struct Segment {
    list: Vec<CompactEntry>,
    chunk: Chunk,
    first_key: CompactKey,
    last_key: CompactKey,
    sorted: u16,
}

fn search_keys(list: &[CompactEntry], ck: CompactKey) -> (usize, bool) {
    let i = list.partition_point(|e| e.key < ck);
    (i, i < list.len() && list[i].key == ck)
}

impl Segment {
    fn new(chunk: Chunk) -> Self {
        Segment {
            list: Vec::new(),
            chunk,
            first_key: u16::MAX,
            last_key: 0,
            sorted: 0,
        }
    }

    fn compact_key(&self, id: NeedleId) -> CompactKey {
        (id.0 - SEGMENT_CHUNK_SIZE * self.chunk) as CompactKey
    }

    /// Binary search for a compact key. Returns (index, found).
    /// If not found, index is the insertion point.
    fn bsearch(&self, id: NeedleId) -> (usize, bool) {
        let ck = self.compact_key(id);

        if self.list.is_empty() {
            return (0, false);
        }
        if ck > self.last_key {
            return (self.list.len(), false);
        }
        let sorted = self.sorted as usize;
        if ck < self.first_key {
            return (sorted, false);
        }
        if let (i, true) = search_keys(&self.list[..sorted], ck) {
            return (i, true);
        }
        let (j, found) = search_keys(&self.list[sorted..], ck);
        (sorted + j, found)
    }

    /// Insert or update. Returns old NeedleValue if updating.
    fn set(&mut self, id: NeedleId, offset: Offset, size: Size) -> Option<NeedleValue> {
        let (i, found) = self.bsearch(id);

        if found {
            let old = self.list[i].to_needle_value();
            let mut offset_bytes = [0u8; OFFSET_SIZE];
            offset.to_bytes(&mut offset_bytes);
            self.list[i].offset = offset_bytes;
            self.list[i].size = size;
            return Some(old);
        }

        // Insert at sorted position
        let ck = self.compact_key(id);
        let mut offset_bytes = [0u8; OFFSET_SIZE];
        offset.to_bytes(&mut offset_bytes);

        let entry = CompactEntry {
            key: ck,
            offset: offset_bytes,
            size,
        };

        let extends_run =
            self.sorted as usize == self.list.len() && (self.list.is_empty() || ck > self.last_key);

        // Match Go panic: don't exceed segment capacity
        if self.list.len() >= SEGMENT_CHUNK_SIZE as usize {
            panic!(
                "attempted to write more than {} entries on CompactMapSegment",
                SEGMENT_CHUNK_SIZE
            );
        }

        if self.list.len() == SEGMENT_CHUNK_SIZE as usize - 1 {
            // Pin capacity to exact size when maxing out
            let mut new_list = Vec::with_capacity(SEGMENT_CHUNK_SIZE as usize);
            new_list.extend_from_slice(&self.list[..i]);
            new_list.push(entry);
            new_list.extend_from_slice(&self.list[i..]);
            self.list = new_list;
        } else {
            self.list.insert(i, entry);
        }

        if extends_run {
            self.sorted += 1;
        }
        if ck < self.first_key {
            self.first_key = ck;
        }
        if ck > self.last_key {
            self.last_key = ck;
        }
        if self.list.len() - self.sorted as usize >= SEGMENT_TAIL_SIZE {
            self.merge_tail();
        }

        None
    }

    /// Merges the tail `list[sorted..]` into the main run `list[..sorted]`,
    /// moving only the main entries above the tail's smallest key.
    fn merge_tail(&mut self) {
        let mut buf = [CompactEntry {
            key: 0,
            offset: [0u8; OFFSET_SIZE],
            size: Size(0),
        }; SEGMENT_TAIL_SIZE];
        let sorted = self.sorted as usize;
        let n_tail = self.list.len() - sorted;
        buf[..n_tail].copy_from_slice(&self.list[sorted..]);
        let mut end = self.list.len();
        let mut head = sorted;
        for t in buf[..n_tail].iter().rev() {
            let (p, _) = search_keys(&self.list[..head], t.key);
            let n = head - p;
            self.list.copy_within(p..head, end - n);
            end -= n + 1;
            head = p;
            self.list[end] = *t;
        }
        self.sorted = self.list.len() as u16;
    }

    fn get(&self, id: NeedleId) -> Option<NeedleValue> {
        let (i, found) = self.bsearch(id);
        if found {
            Some(self.list[i].to_needle_value())
        } else {
            None
        }
    }

    /// Mark as deleted by negating size. Returns previous size if not already deleted.
    /// Matches Go behavior: checks !IsDeleted() (i.e., size >= 0).
    fn delete(&mut self, id: NeedleId) -> Option<Size> {
        let (i, found) = self.bsearch(id);
        if found && !self.list[i].size.is_deleted() {
            let old_size = self.list[i].size;
            if self.list[i].size.0 == 0 {
                self.list[i].size = TOMBSTONE_FILE_SIZE;
            } else {
                self.list[i].size = Size(-self.list[i].size.0);
            }
            Some(old_size)
        } else {
            None
        }
    }

    fn remove(&mut self, id: NeedleId) -> Option<NeedleValue> {
        let (i, found) = self.bsearch(id);
        if !found {
            return None;
        }
        let entry = self.list.remove(i);
        if i < self.sorted as usize {
            self.sorted -= 1;
        }
        if self.list.is_empty() {
            self.first_key = u16::MAX;
            self.last_key = 0;
            return Some(entry.to_needle_value());
        }
        self.first_key = self.list[0].key;
        self.last_key = self.list[self.list.len() - 1].key;
        let head = self.sorted as usize;
        if head > 0 && head < self.list.len() {
            self.first_key = self.first_key.min(self.list[head].key);
            self.last_key = self.last_key.max(self.list[head - 1].key);
        }
        Some(entry.to_needle_value())
    }

    fn visit<E>(
        &self,
        f: &mut impl FnMut(NeedleId, &NeedleValue) -> Result<(), E>,
    ) -> Result<(), E> {
        let (mut head, mut tail) = self.list.split_at(self.sorted as usize);
        loop {
            let entry = match (head.first(), tail.first()) {
                (Some(h), Some(t)) if h.key < t.key => {
                    head = &head[1..];
                    h
                }
                (_, Some(t)) => {
                    tail = &tail[1..];
                    t
                }
                (Some(h), None) => {
                    head = &head[1..];
                    h
                }
                (None, None) => return Ok(()),
            };
            let id = NeedleId(SEGMENT_CHUNK_SIZE * self.chunk + entry.key as u64);
            f(id, &entry.to_needle_value())?;
        }
    }
}

/// Memory-efficient map of NeedleId -> (Offset, Size).
/// Segments NeedleIds into chunks of 50,000 and stores compact 10-byte entries
/// in sorted arrays, using only 2 bytes for the key within each segment.
pub struct CompactMap {
    segments: HashMap<Chunk, Segment>,
}

impl CompactMap {
    pub fn new() -> Self {
        CompactMap {
            segments: HashMap::new(),
        }
    }

    fn _segment_for_key(&mut self, id: NeedleId) -> &mut Segment {
        let chunk = id.0 / SEGMENT_CHUNK_SIZE;
        self.segments
            .entry(chunk)
            .or_insert_with(|| Segment::new(chunk))
    }

    /// Insert or update. Returns old NeedleValue if updating.
    pub fn set(&mut self, id: NeedleId, offset: Offset, size: Size) -> Option<NeedleValue> {
        let chunk = id.0 / SEGMENT_CHUNK_SIZE;
        let segment = self
            .segments
            .entry(chunk)
            .or_insert_with(|| Segment::new(chunk));
        segment.set(id, offset, size)
    }

    pub fn get(&self, id: NeedleId) -> Option<NeedleValue> {
        let chunk = id.0 / SEGMENT_CHUNK_SIZE;
        self.segments.get(&chunk)?.get(id)
    }

    /// Mark as deleted. Returns previous size if was valid.
    pub fn delete(&mut self, id: NeedleId) -> Option<Size> {
        let chunk = id.0 / SEGMENT_CHUNK_SIZE;
        self.segments.get_mut(&chunk)?.delete(id)
    }

    /// Remove entry entirely (used during idx loading).
    pub fn remove(&mut self, id: NeedleId) -> Option<NeedleValue> {
        let chunk = id.0 / SEGMENT_CHUNK_SIZE;
        self.segments.get_mut(&chunk)?.remove(id)
    }

    /// Iterate all entries in ascending NeedleId order.
    pub fn ascending_visit<F, E>(&self, mut f: F) -> Result<(), E>
    where
        F: FnMut(NeedleId, &NeedleValue) -> Result<(), E>,
    {
        let mut chunks: Vec<Chunk> = self.segments.keys().copied().collect();
        chunks.sort_unstable();

        for chunk in chunks {
            self.segments[&chunk].visit(&mut f)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offset(v: u32) -> Offset {
        Offset::from_actual_offset(v as i64 * NEEDLE_PADDING_SIZE as i64)
    }

    #[test]
    fn test_compact_map_basic() {
        let mut m = CompactMap::new();

        // Insert
        assert!(m.set(NeedleId(1), offset(100), Size(50)).is_none());
        assert!(m.set(NeedleId(2), offset(200), Size(60)).is_none());

        // Get
        let nv = m.get(NeedleId(1)).unwrap();
        assert_eq!(nv.size, Size(50));

        // Update returns old value
        let old = m.set(NeedleId(1), offset(300), Size(70)).unwrap();
        assert_eq!(old.size, Size(50));

        // Get updated value
        let nv = m.get(NeedleId(1)).unwrap();
        assert_eq!(nv.size, Size(70));

        // Miss
        assert!(m.get(NeedleId(999)).is_none());
    }

    #[test]
    fn test_compact_map_delete() {
        let mut m = CompactMap::new();
        m.set(NeedleId(1), offset(100), Size(50));

        // Delete returns old size
        let old = m.delete(NeedleId(1)).unwrap();
        assert_eq!(old, Size(50));

        // Get returns deleted (negative size)
        let nv = m.get(NeedleId(1)).unwrap();
        assert!(nv.size.is_deleted());

        // Delete again returns None (already deleted)
        assert!(m.delete(NeedleId(1)).is_none());
    }

    #[test]
    fn test_compact_map_zero_size_delete() {
        let mut m = CompactMap::new();
        m.set(NeedleId(1), offset(100), Size(0));

        let old = m.delete(NeedleId(1)).unwrap();
        assert_eq!(old, Size(0));

        let nv = m.get(NeedleId(1)).unwrap();
        assert_eq!(nv.size, TOMBSTONE_FILE_SIZE);
    }

    #[test]
    fn test_compact_map_cross_segment() {
        let mut m = CompactMap::new();

        // Insert across multiple segments
        m.set(NeedleId(1), offset(1), Size(1));
        m.set(NeedleId(50_000), offset(2), Size(2));
        m.set(NeedleId(100_000), offset(3), Size(3));

        assert_eq!(m.get(NeedleId(1)).unwrap().size, Size(1));
        assert_eq!(m.get(NeedleId(50_000)).unwrap().size, Size(2));
        assert_eq!(m.get(NeedleId(100_000)).unwrap().size, Size(3));
    }

    #[test]
    fn test_compact_map_ascending_visit() {
        let mut m = CompactMap::new();
        m.set(NeedleId(100_005), offset(3), Size(3));
        m.set(NeedleId(5), offset(1), Size(1));
        m.set(NeedleId(50_005), offset(2), Size(2));

        let mut visited = Vec::new();
        m.ascending_visit(|id, nv| {
            visited.push((id, nv.size));
            Ok::<_, String>(())
        })
        .unwrap();

        assert_eq!(visited.len(), 3);
        assert_eq!(visited[0].0, NeedleId(5));
        assert_eq!(visited[1].0, NeedleId(50_005));
        assert_eq!(visited[2].0, NeedleId(100_005));
    }

    #[test]
    fn test_compact_map_remove() {
        let mut m = CompactMap::new();
        m.set(NeedleId(1), offset(100), Size(50));
        m.set(NeedleId(2), offset(200), Size(60));

        let removed = m.remove(NeedleId(1)).unwrap();
        assert_eq!(removed.size, Size(50));

        assert!(m.get(NeedleId(1)).is_none());
        assert_eq!(m.get(NeedleId(2)).unwrap().size, Size(60));
    }

    #[test]
    fn test_compact_map_reverse_insert_order() {
        let mut m = CompactMap::new();
        // Insert in reverse order to test sorted insert
        for i in (0..100).rev() {
            m.set(NeedleId(i), offset(i as u32), Size(i as i32));
        }
        for i in 0..100 {
            assert_eq!(m.get(NeedleId(i)).unwrap().size, Size(i as i32));
        }
    }

    fn check_segment_runs(seg: &Segment) {
        let sorted = seg.sorted as usize;
        assert!(sorted <= seg.list.len());
        assert!(seg.list.len() - sorted < SEGMENT_TAIL_SIZE);
        for run in [&seg.list[..sorted], &seg.list[sorted..]] {
            assert!(run.windows(2).all(|w| w[0].key < w[1].key));
        }
        if let (Some(first), Some(last)) = (
            seg.list.iter().map(|e| e.key).min(),
            seg.list.iter().map(|e| e.key).max(),
        ) {
            assert_eq!((seg.first_key, seg.last_key), (first, last));
        }
    }

    /// Keys from k batches of batch_size ids taking turns, as pooled batches write a volume.
    fn interleaved_keys(n: usize, k: usize, batch_size: u64) -> Vec<u64> {
        let mut next = 1u64;
        let mut batches: Vec<(u64, u64)> = (0..k)
            .map(|_| {
                next += batch_size;
                (next - batch_size, next)
            })
            .collect();
        let mut keys = Vec::with_capacity(n);
        let mut i = 0;
        while keys.len() < n {
            if batches[i].0 == batches[i].1 {
                next += batch_size;
                batches[i] = (next - batch_size, next);
            }
            keys.push(batches[i].0);
            batches[i].0 += 1;
            i = (i + 1) % k;
        }
        keys
    }

    #[test]
    fn test_compact_map_shuffled_segment_stays_ordered() {
        let mut keys: Vec<u64> = (0..SEGMENT_CHUNK_SIZE).collect();
        let mut state = 123_456_789u64;
        for i in (1..keys.len()).rev() {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            keys.swap(i, (state >> 33) as usize % (i + 1));
        }
        let mut m = CompactMap::new();
        for (n, &k) in keys.iter().enumerate() {
            m.set(NeedleId(k), offset(1), Size(1));
            if n % 997 == 0 {
                check_segment_runs(&m.segments[&0]);
            }
        }
        check_segment_runs(&m.segments[&0]);
        assert_eq!(m.segments[&0].list.capacity(), SEGMENT_CHUNK_SIZE as usize);
        let mut want = 0u64;
        m.ascending_visit(|id, _| {
            assert_eq!(id, NeedleId(want));
            want += 1;
            Ok::<_, ()>(())
        })
        .unwrap();
        assert_eq!(want, SEGMENT_CHUNK_SIZE);
    }

    #[test]
    fn test_compact_map_matches_reference() {
        use std::collections::BTreeMap;
        let mut state = 42u64;
        let mut rnd = |n: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % n
        };
        let mut keys = interleaved_keys(60_000, 8, 300);
        for k in keys.iter_mut() {
            if rnd(4) == 0 {
                *k = rnd(3 * SEGMENT_CHUNK_SIZE);
            }
        }

        let mut m = CompactMap::new();
        let mut reference: BTreeMap<u64, (u32, i32)> = BTreeMap::new();
        let check = |m: &CompactMap, reference: &BTreeMap<u64, (u32, i32)>| {
            for seg in m.segments.values() {
                check_segment_runs(seg);
            }
            let mut got = Vec::new();
            m.ascending_visit(|id, nv| {
                got.push((id.0, (nv.offset.to_actual_offset(), nv.size.0)));
                Ok::<_, ()>(())
            })
            .unwrap();
            let want: Vec<_> = reference
                .iter()
                .map(|(&k, &(o, sz))| (k, (offset(o).to_actual_offset(), sz)))
                .collect();
            assert_eq!(got, want);
        };

        for (step, &key) in keys.iter().enumerate() {
            let id = NeedleId(key);
            let existing = reference.get(&key).copied();
            match rnd(10) {
                0..=6 => {
                    let e = (step as u32 + 1, rnd(3) as i32);
                    let old = m.set(id, offset(e.0), Size(e.1));
                    assert_eq!(
                        old.map(|nv| (nv.offset, nv.size.0)),
                        existing.map(|(o, sz)| (offset(o), sz))
                    );
                    reference.insert(key, e);
                }
                7 => {
                    let mut want = None;
                    if let Some((o, sz)) = existing {
                        if !Size(sz).is_deleted() {
                            want = Some(Size(sz));
                            let nsz = if sz == 0 { TOMBSTONE_FILE_SIZE.0 } else { -sz };
                            reference.insert(key, (o, nsz));
                        }
                    }
                    assert_eq!(m.delete(id), want);
                }
                8 => {
                    assert_eq!(m.remove(id).is_some(), existing.is_some());
                    reference.remove(&key);
                }
                _ => {
                    let got = m.get(id).map(|nv| (nv.offset, nv.size.0));
                    assert_eq!(got, existing.map(|(o, sz)| (offset(o), sz)));
                }
            }
            if step % 5000 == 0 {
                check(&m, &reference);
            }
        }
        check(&m, &reference);
    }
}
