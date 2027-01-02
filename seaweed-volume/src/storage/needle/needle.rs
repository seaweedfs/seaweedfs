//! Needle: the individual file object stored in a volume.
//!
//! Binary format (Version 2/3):
//!   Header (16 bytes): Cookie(4) + NeedleId(8) + Size(4)
//!   Body (Size bytes):
//!     DataSize(4) + Data(DataSize) + Flags(1)
//!     [if HasName]:    NameSize(1) + Name(NameSize)
//!     [if HasMime]:    MimeSize(1) + Mime(MimeSize)
//!     [if HasLastMod]: LastModified(5)
//!     [if HasTtl]:     TTL(2)
//!     [if HasPairs]:   PairsSize(2) + Pairs(PairsSize)
//!   Tail:
//!     Checksum(4) + [if V3: AppendAtNs(8)] + Padding(0-7)

use super::crc::{CRC, TOMBSTONE_CHECKSUM};
use super::ttl::TTL;
use crate::storage::types::*;

// Flag bits (matching Go constants)
pub const FLAG_IS_COMPRESSED: u8 = 0x01;
pub const FLAG_HAS_NAME: u8 = 0x02;
pub const FLAG_HAS_MIME: u8 = 0x04;
pub const FLAG_HAS_LAST_MODIFIED_DATE: u8 = 0x08;
pub const FLAG_HAS_TTL: u8 = 0x10;
pub const FLAG_HAS_PAIRS: u8 = 0x20;
pub const FLAG_IS_CHUNK_MANIFEST: u8 = 0x80;

pub const LAST_MODIFIED_BYTES_LENGTH: usize = 5;
pub const TTL_BYTES_LENGTH: usize = 2;

#[derive(Debug, Clone, Default)]
pub struct Needle {
    pub cookie: Cookie,
    pub id: NeedleId,
    pub size: Size, // sum of body content fields

    // Version 2+ fields
    pub data_size: u32,
    pub data: Vec<u8>,
    pub flags: u8,
    pub name_size: u8,
    pub name: Vec<u8>, // max 255 bytes
    pub mime_size: u8,
    pub mime: Vec<u8>, // max 255 bytes
    pub pairs_size: u16,
    pub pairs: Vec<u8>,     // max 64KB, JSON
    pub last_modified: u64, // stored as 5 bytes on disk
    pub ttl: Option<TTL>,

    // Tail fields
    pub checksum: CRC,
    pub append_at_ns: u64, // Version 3 only
    pub padding: Vec<u8>,
}

impl Needle {
    // ---- Flag accessors (matching Go) ----

    pub fn is_compressed(&self) -> bool {
        self.flags & FLAG_IS_COMPRESSED != 0
    }
    pub fn set_is_compressed(&mut self) {
        self.flags |= FLAG_IS_COMPRESSED;
    }

    pub fn has_name(&self) -> bool {
        self.flags & FLAG_HAS_NAME != 0
    }
    pub fn set_has_name(&mut self) {
        self.flags |= FLAG_HAS_NAME;
    }

    pub fn has_mime(&self) -> bool {
        self.flags & FLAG_HAS_MIME != 0
    }
    pub fn set_has_mime(&mut self) {
        self.flags |= FLAG_HAS_MIME;
    }

    pub fn has_last_modified_date(&self) -> bool {
        self.flags & FLAG_HAS_LAST_MODIFIED_DATE != 0
    }
    pub fn set_has_last_modified_date(&mut self) {
        self.flags |= FLAG_HAS_LAST_MODIFIED_DATE;
    }

    pub fn has_ttl(&self) -> bool {
        self.flags & FLAG_HAS_TTL != 0
    }
    pub fn set_has_ttl(&mut self) {
        self.flags |= FLAG_HAS_TTL;
    }

    pub fn has_pairs(&self) -> bool {
        self.flags & FLAG_HAS_PAIRS != 0
    }
    pub fn set_has_pairs(&mut self) {
        self.flags |= FLAG_HAS_PAIRS;
    }

    pub fn is_chunk_manifest(&self) -> bool {
        self.flags & FLAG_IS_CHUNK_MANIFEST != 0
    }
    pub fn set_is_chunk_manifest(&mut self) {
        self.flags |= FLAG_IS_CHUNK_MANIFEST;
    }

    // ---- Header parsing ----

    /// Parse the 16-byte needle header.
    pub fn parse_header(bytes: &[u8]) -> (Cookie, NeedleId, Size) {
        assert!(bytes.len() >= NEEDLE_HEADER_SIZE);
        let cookie = Cookie::from_bytes(&bytes[0..COOKIE_SIZE]);
        let id = NeedleId::from_bytes(&bytes[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);
        let size = Size::from_bytes(&bytes[COOKIE_SIZE + NEEDLE_ID_SIZE..NEEDLE_HEADER_SIZE]);
        (cookie, id, size)
    }

    /// Parse needle header into self.
    pub fn read_header(&mut self, bytes: &[u8]) {
        let (cookie, id, size) = Self::parse_header(bytes);
        self.cookie = cookie;
        self.id = id;
        self.size = size;
    }

    // ---- Body reading (Version 2/3) ----

    /// Read version 2/3 body metadata only — skips copying the data payload.
    /// Sets `data_size` and all metadata fields but leaves `data` empty.
    pub fn read_body_v2_meta_only(&mut self, bytes: &[u8]) -> Result<(), NeedleError> {
        let len_bytes = bytes.len();
        let mut index = 0;

        // DataSize (4 bytes)
        if index + 4 > len_bytes {
            return Err(NeedleError::IndexOutOfRange(1));
        }
        self.data_size = u32::from_be_bytes([
            bytes[index],
            bytes[index + 1],
            bytes[index + 2],
            bytes[index + 3],
        ]);
        index += 4;

        // Skip data bytes (do NOT copy them)
        if index + self.data_size as usize > len_bytes {
            return Err(NeedleError::IndexOutOfRange(1));
        }
        index += self.data_size as usize;

        // Read non-data metadata
        self.read_body_v2_non_data(&bytes[index..])?;
        Ok(())
    }

    /// Read full needle from bytes but skip copying the data payload.
    /// Sets all metadata fields, checksum, etc. but leaves `data` empty.
    pub fn read_bytes_meta_only(
        &mut self,
        bytes: &[u8],
        offset: i64,
        expected_size: Size,
        version: Version,
    ) -> Result<(), NeedleError> {
        self.read_header(bytes);

        if self.size != expected_size {
            return Err(NeedleError::SizeMismatch {
                offset,
                id: self.id,
                found: self.size,
                expected: expected_size,
            });
        }

        let body_start = NEEDLE_HEADER_SIZE;
        let body_end = body_start + self.size.0 as usize;

        if version == VERSION_1 {
            // V1 has no metadata — data is the entire body
            self.data_size = self.size.0 as u32;
        } else if self.size.0 == 0 {
            // Tombstones have no DataSize/body section; metadata starts at the tail.
            self.data_size = 0;
        } else {
            self.read_body_v2_meta_only(&bytes[body_start..body_end])?;
        }

        // Read tail but skip CRC validation (no data to check against)
        self.read_tail_meta_only(&bytes[body_end..], version)?;
        Ok(())
    }

    /// Paged meta-only parse: accepts the 20-byte header+DataSize prefix and the
    /// meta tail bytes (everything after the data payload). This avoids reading
    /// the data payload from disk at all, matching Go's `ReadNeedleMeta`.
    pub fn read_paged_meta(
        &mut self,
        header_bytes: &[u8], // first 20 bytes: NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE
        meta_bytes: &[u8],   // tail: non-data body metadata + checksum + timestamp + padding
        offset: i64,
        expected_size: Size,
        version: Version,
    ) -> Result<(), NeedleError> {
        // Parse the 16-byte header
        self.read_header(header_bytes);

        if self.size != expected_size {
            return Err(NeedleError::SizeMismatch {
                offset,
                id: self.id,
                found: self.size,
                expected: expected_size,
            });
        }

        if version == VERSION_1 {
            self.data_size = self.size.0 as u32;
        } else if self.size.0 == 0 {
            // Tombstone
            self.data_size = 0;
        } else {
            // Extract DataSize from bytes 16..20
            self.data_size = u32::from_be_bytes([
                header_bytes[NEEDLE_HEADER_SIZE],
                header_bytes[NEEDLE_HEADER_SIZE + 1],
                header_bytes[NEEDLE_HEADER_SIZE + 2],
                header_bytes[NEEDLE_HEADER_SIZE + 3],
            ]);

            // meta_bytes starts with the non-data body metadata (flags, name, mime, etc.)
            // followed by the tail (checksum + timestamp + padding).
            // readNeedleDataVersion2NonData returns the index where it stopped.
            let index = self.read_body_v2_non_data(meta_bytes)?;
            self.read_tail_meta_only(&meta_bytes[index..], version)?;
            return Ok(());
        }

        // For VERSION_1 or tombstones, meta_bytes IS the tail
        self.read_tail_meta_only(meta_bytes, version)?;
        Ok(())
    }

    /// Read tail without CRC validation (used when data was not read).
    fn read_tail_meta_only(
        &mut self,
        tail_bytes: &[u8],
        version: Version,
    ) -> Result<(), NeedleError> {
        if tail_bytes.len() < NEEDLE_CHECKSUM_SIZE {
            return Err(NeedleError::TailTooShort);
        }

        self.checksum = CRC(u32::from_be_bytes([
            tail_bytes[0],
            tail_bytes[1],
            tail_bytes[2],
            tail_bytes[3],
        ]));

        if version == VERSION_3 {
            let ts_offset = NEEDLE_CHECKSUM_SIZE;
            if tail_bytes.len() < ts_offset + TIMESTAMP_SIZE {
                return Err(NeedleError::TailTooShort);
            }
            self.append_at_ns = u64::from_be_bytes([
                tail_bytes[ts_offset],
                tail_bytes[ts_offset + 1],
                tail_bytes[ts_offset + 2],
                tail_bytes[ts_offset + 3],
                tail_bytes[ts_offset + 4],
                tail_bytes[ts_offset + 5],
                tail_bytes[ts_offset + 6],
                tail_bytes[ts_offset + 7],
            ]);
        }

        Ok(())
    }

    /// Read the version 2/3 body data from bytes (size bytes starting after header).
    /// Returns IndexOutOfRange errors for truncated data (matching Go's readNeedleDataVersion2).
    pub fn read_body_v2(&mut self, bytes: &[u8]) -> Result<(), NeedleError> {
        let len_bytes = bytes.len();
        let mut index = 0;

        // DataSize (4 bytes)
        if index + 4 > len_bytes {
            return Ok(()); // tolerate EOF
        }
        self.data_size = u32::from_be_bytes([
            bytes[index],
            bytes[index + 1],
            bytes[index + 2],
            bytes[index + 3],
        ]);
        index += 4;

        // Data
        if index + self.data_size as usize > len_bytes {
            return Err(NeedleError::IndexOutOfRange(1));
        }
        self.data = bytes[index..index + self.data_size as usize].to_vec();
        index += self.data_size as usize;

        // Read non-data metadata
        self.read_body_v2_non_data(&bytes[index..])?;
        Ok(())
    }

    /// Read version 2/3 metadata fields (everything after Data).
    /// Returns IndexOutOfRange errors for truncated data (matching Go's readNeedleDataVersion2).
    fn read_body_v2_non_data(&mut self, bytes: &[u8]) -> Result<usize, NeedleError> {
        let len_bytes = bytes.len();
        let mut index = 0;

        // Flags (1 byte)
        if index < len_bytes {
            self.flags = bytes[index];
            index += 1;
        } else {
            return Ok(index);
        }

        // Name
        if index < len_bytes && self.has_name() {
            self.name_size = bytes[index];
            index += 1;
            if index + self.name_size as usize > len_bytes {
                return Err(NeedleError::IndexOutOfRange(2));
            }
            self.name = bytes[index..index + self.name_size as usize].to_vec();
            index += self.name_size as usize;
        }

        // Mime
        if index < len_bytes && self.has_mime() {
            self.mime_size = bytes[index];
            index += 1;
            if index + self.mime_size as usize > len_bytes {
                return Err(NeedleError::IndexOutOfRange(3));
            }
            self.mime = bytes[index..index + self.mime_size as usize].to_vec();
            index += self.mime_size as usize;
        }

        // LastModified (5 bytes)
        if index < len_bytes && self.has_last_modified_date() {
            if index + LAST_MODIFIED_BYTES_LENGTH > len_bytes {
                return Err(NeedleError::IndexOutOfRange(4));
            }
            self.last_modified = bytes_to_u64_5(&bytes[index..index + LAST_MODIFIED_BYTES_LENGTH]);
            index += LAST_MODIFIED_BYTES_LENGTH;
        }

        // TTL (2 bytes)
        if index < len_bytes && self.has_ttl() {
            if index + TTL_BYTES_LENGTH > len_bytes {
                return Err(NeedleError::IndexOutOfRange(5));
            }
            self.ttl = Some(TTL::from_bytes(&bytes[index..index + TTL_BYTES_LENGTH]));
            index += TTL_BYTES_LENGTH;
        }

        // Pairs
        if index < len_bytes && self.has_pairs() {
            if index + 2 > len_bytes {
                return Err(NeedleError::IndexOutOfRange(6));
            }
            self.pairs_size = u16::from_be_bytes([bytes[index], bytes[index + 1]]);
            index += 2;
            if index + self.pairs_size as usize > len_bytes {
                return Err(NeedleError::IndexOutOfRange(7));
            }
            self.pairs = bytes[index..index + self.pairs_size as usize].to_vec();
            index += self.pairs_size as usize;
        }

        Ok(index)
    }

    // ---- Tail reading ----

    /// Read the needle tail (checksum + optional timestamp + padding).
    pub fn read_tail(&mut self, tail_bytes: &[u8], version: Version) -> Result<(), NeedleError> {
        if tail_bytes.len() < NEEDLE_CHECKSUM_SIZE {
            return Err(NeedleError::TailTooShort);
        }

        let expected_checksum = CRC(u32::from_be_bytes([
            tail_bytes[0],
            tail_bytes[1],
            tail_bytes[2],
            tail_bytes[3],
        ]));

        if !self.data.is_empty() {
            let data_checksum = CRC::new(&self.data);
            // Go double-checks: n.Checksum != crc && uint32(n.Checksum) != crc.Value()
            // The crc.Value() path is a deprecated legacy transform for backward compat
            // with seaweed versions prior to commit 056c480eb.
            if expected_checksum != data_checksum
                && expected_checksum.0 != data_checksum.legacy_value()
            {
                return Err(NeedleError::CrcMismatch {
                    needle_id: self.id,
                    got: data_checksum.0,
                    want: expected_checksum.0,
                });
            }
            self.checksum = data_checksum;
        } else {
            self.checksum = expected_checksum;
        }

        if version == VERSION_3 {
            let ts_offset = NEEDLE_CHECKSUM_SIZE;
            if tail_bytes.len() < ts_offset + TIMESTAMP_SIZE {
                return Err(NeedleError::TailTooShort);
            }
            self.append_at_ns = u64::from_be_bytes([
                tail_bytes[ts_offset],
                tail_bytes[ts_offset + 1],
                tail_bytes[ts_offset + 2],
                tail_bytes[ts_offset + 3],
                tail_bytes[ts_offset + 4],
                tail_bytes[ts_offset + 5],
                tail_bytes[ts_offset + 6],
                tail_bytes[ts_offset + 7],
            ]);
        }

        Ok(())
    }

    // ---- Full read from bytes ----

    /// Read a complete needle from its raw bytes (header + body + tail).
    pub fn read_bytes(
        &mut self,
        bytes: &[u8],
        offset: i64,
        expected_size: Size,
        version: Version,
    ) -> Result<(), NeedleError> {
        self.read_header(bytes);

        if self.size != expected_size {
            return Err(NeedleError::SizeMismatch {
                offset,
                id: self.id,
                found: self.size,
                expected: expected_size,
            });
        }

        let body_start = NEEDLE_HEADER_SIZE;
        let body_end = body_start + self.size.0 as usize;

        if version == VERSION_1 {
            self.data = bytes[body_start..body_end].to_vec();
            self.data_size = self.data.len() as u32;
        } else {
            self.read_body_v2(&bytes[body_start..body_end])?;
            if self.size.0 > 0 && self.data.is_empty() {
                // A needle with no data is written with size 0, and the checksum of empty
                // data is not checked.
                return Err(NeedleError::NoData {
                    offset,
                    id: self.id,
                    size: self.size,
                });
            }
        }

        self.read_tail(&bytes[body_end..], version)?;
        Ok(())
    }

    // ---- Comparison with a stored record ----

    /// Reads only the header (cookie, id and size) of the record of `size`
    /// at `offset`, for a write that is appended whatever the record holds
    /// but still checks its cookie against it. `NotComparable`, as from
    /// `compare_stored`, when the offset holds another record or the read
    /// fails. Mirrors Go's Needle.StoredHeader.
    pub fn stored_header(
        &self,
        mut read_at: impl FnMut(&mut [u8], u64) -> std::io::Result<()>,
        offset: u64,
        size: Size,
    ) -> Result<Needle, NotComparable> {
        let mut head = [0u8; NEEDLE_HEADER_SIZE];
        read_at(&mut head, offset).map_err(|_| NotComparable)?;
        self.parse_stored_header(&head, size)
    }

    /// The header at the start of `head`, which must be this needle's record
    /// of `size`.
    fn parse_stored_header(&self, head: &[u8], size: Size) -> Result<Needle, NotComparable> {
        let mut stored = Needle::default();
        stored.read_header(head);
        if stored.id != self.id || stored.size != size {
            return Err(NotComparable);
        }
        Ok(stored)
    }

    /// Reports whether the record of `size` at `offset`, read through
    /// `read_at`, holds this needle's cookie, checksum and data: the answer
    /// of reading it with `read_bytes` and comparing cookie, checksum and
    /// data, as a write of an existing file id does, while holding at most
    /// `buf.len()` bytes of the data at a time. It also returns the stored
    /// header (cookie, id and size) for the write's cookie check and, when
    /// the record could be read to its end, its flags (whether it has a TTL).
    /// A record with another cookie is not the same, and its data is not read.
    ///
    /// A record that fails `read_bytes`' checks (sizes out of range, a CRC
    /// that does not match its data) is reported as not the same, as
    /// `read_bytes`' error is. `NotComparable` when the offset holds another
    /// record, the read fails or the record is version 1: the caller then
    /// compares the way it would without this.
    pub fn compare_stored(
        &self,
        mut read_at: impl FnMut(&mut [u8], u64) -> std::io::Result<()>,
        offset: u64,
        size: Size,
        version: Version,
        buf: &mut [u8],
    ) -> Result<(Needle, bool), NotComparable> {
        if version == VERSION_1 || size.0 < DATA_SIZE_SIZE as i32 || buf.is_empty() {
            return Err(NotComparable);
        }
        let mut head = [0u8; NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE];
        read_at(&mut head, offset).map_err(|_| NotComparable)?;
        let mut stored = self.parse_stored_header(&head, size)?;
        if stored.cookie != self.cookie {
            return Ok((stored, false));
        }
        let data_size = u32::from_be_bytes([
            head[NEEDLE_HEADER_SIZE],
            head[NEEDLE_HEADER_SIZE + 1],
            head[NEEDLE_HEADER_SIZE + 2],
            head[NEEDLE_HEADER_SIZE + 3],
        ]);
        if u64::from(data_size) + DATA_SIZE_SIZE as u64 > size.0 as u64
            || data_size as usize != self.data.len()
        {
            return Ok((stored, false));
        }
        let data_size = data_size as usize;

        let mut crc = CRC(0);
        let data_start = offset + head.len() as u64;
        let mut done = 0;
        while done < data_size {
            let len = buf.len().min(data_size - done);
            let chunk = &mut buf[..len];
            read_at(chunk, data_start + done as u64).map_err(|_| NotComparable)?;
            if chunk[..] != self.data[done..done + len] {
                return Ok((stored, false));
            }
            crc = crc.update(chunk);
            done += len;
        }

        // The fields after the data, then the checksum and the rest of the
        // record's tail, which read_bytes requires too.
        let body_rest = size.0 as usize - DATA_SIZE_SIZE - data_size;
        let tail_len = get_actual_size(size, version) as usize - head.len() - data_size;
        let mut tail = vec![0u8; tail_len];
        read_at(&mut tail, data_start + data_size as u64).map_err(|_| NotComparable)?;
        if stored.read_body_v2_non_data(&tail[..body_rest]).is_err() {
            return Ok((stored, false));
        }
        let mut checksum = CRC(u32::from_be_bytes([
            tail[body_rest],
            tail[body_rest + 1],
            tail[body_rest + 2],
            tail[body_rest + 3],
        ]));
        if data_size > 0 {
            if checksum != crc && checksum.0 != crc.legacy_value() {
                return Ok((stored, false));
            }
            checksum = crc;
        }
        stored.checksum = checksum;
        let same = stored.cookie == self.cookie && checksum == self.checksum;
        Ok((stored, same))
    }

    // ---- Write (serialize) ----

    /// Serialize the needle to bytes for writing to a .dat file (Version 2/3).
    pub fn write_bytes(&mut self, version: Version) -> Vec<u8> {
        // Compute sizes (matching Go writeNeedleCommon)
        if self.name.len() >= 255 {
            self.name_size = 255;
        } else {
            self.name_size = self.name.len() as u8;
        }
        self.data_size = self.data.len() as u32;
        self.mime_size = self.mime.len() as u8;

        // Compute n.Size (body size, excluding header)
        if version == VERSION_1 {
            self.size = Size(self.data_size as i32);
        } else if self.data_size > 0 {
            let mut s: i32 = 4 + self.data_size as i32 + 1; // DataSize + Data + Flags
            if self.has_name() {
                s += 1 + self.name_size as i32;
            }
            if self.has_mime() {
                s += 1 + self.mime_size as i32;
            }
            if self.has_last_modified_date() {
                s += LAST_MODIFIED_BYTES_LENGTH as i32;
            }
            if self.has_ttl() {
                s += TTL_BYTES_LENGTH as i32;
            }
            if self.has_pairs() {
                s += 2 + self.pairs_size as i32;
            }
            self.size = Size(s);
        } else {
            self.size = Size(0);
        }

        // The record is built in a buffer of its own length: one that grew as
        // the fields were appended doubled once the data had filled it.
        let mut buf = Vec::with_capacity(get_actual_size(self.size, version) as usize);

        // Header: Cookie(4) + NeedleId(8) + Size(4) = 16 bytes
        let mut header = [0u8; NEEDLE_HEADER_SIZE];
        self.cookie.to_bytes(&mut header[0..COOKIE_SIZE]);
        self.id
            .to_bytes(&mut header[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);
        self.size
            .to_bytes(&mut header[COOKIE_SIZE + NEEDLE_ID_SIZE..NEEDLE_HEADER_SIZE]);
        buf.extend_from_slice(&header);

        // Body
        if version == VERSION_1 {
            buf.extend_from_slice(&self.data);
        } else if self.data_size > 0 {
            buf.extend_from_slice(&self.data_size.to_be_bytes());
            buf.extend_from_slice(&self.data);
            buf.push(self.flags);
            if self.has_name() {
                buf.push(self.name_size);
                buf.extend_from_slice(&self.name[..self.name_size as usize]);
            }
            if self.has_mime() {
                buf.push(self.mime_size);
                buf.extend_from_slice(&self.mime);
            }
            if self.has_last_modified_date() {
                // Write 5 bytes of last_modified (lower 5 bytes of u64 big-endian)
                let lm_bytes = self.last_modified.to_be_bytes();
                buf.extend_from_slice(&lm_bytes[8 - LAST_MODIFIED_BYTES_LENGTH..8]);
            }
            if self.has_ttl() {
                if let Some(ref ttl) = self.ttl {
                    let mut ttl_buf = [0u8; 2];
                    ttl.to_bytes(&mut ttl_buf);
                    buf.extend_from_slice(&ttl_buf);
                } else {
                    buf.extend_from_slice(&[0u8; 2]);
                }
            }
            if self.has_pairs() {
                buf.extend_from_slice(&self.pairs_size.to_be_bytes());
                buf.extend_from_slice(&self.pairs);
            }
        }

        // Compute checksum. The record of a delete keeps its own.
        if !self.data.is_empty() || self.checksum != TOMBSTONE_CHECKSUM {
            self.checksum = CRC::new(&self.data);
        }

        // Tail: Checksum + [V3: AppendAtNs] + Padding
        buf.extend_from_slice(&self.checksum.0.to_be_bytes());
        if version == VERSION_3 {
            buf.extend_from_slice(&self.append_at_ns.to_be_bytes());
        }

        // Padding to 8-byte alignment
        let padding = padding_length(self.size, version).0 as usize;
        buf.extend(std::iter::repeat_n(0u8, padding));

        buf
    }

    /// Whether the record, which was read with its checksum, is that of a
    /// delete. Older Go servers wrote the checksum of the deleted data into it.
    /// Where they did not know that one, and in older Rust servers, it is the
    /// same as the record of an empty file, and this is false. Mirrors Go's
    /// Needle.IsTombstone.
    pub fn is_tombstone(&self) -> bool {
        let no_data = CRC::new(&[]);
        self.size.0 == 0 && self.checksum != no_data && self.checksum.0 != no_data.legacy_value()
    }

    /// Total disk size of this needle including header, body, checksum, timestamp, and padding.
    pub fn disk_size(&self, version: Version) -> i64 {
        get_actual_size(self.size, version)
    }

    /// Compute ETag string from checksum (matching Go).
    pub fn etag(&self) -> String {
        etag_from_checksum(self.checksum.0)
    }
}

// ============================================================================
// Helper functions (matching Go)
// ============================================================================

/// Compute padding to align needle to NEEDLE_PADDING_SIZE (8 bytes).
///
/// The sum is formed in i64: a size read from a corrupt header can sit near
/// `i32::MAX`, and adding the header, checksum and timestamp widths to it in
/// i32 would overflow (a panic with overflow checks, a wrapped padding
/// without). The result is at most NEEDLE_PADDING_SIZE, so it fits `Size`.
pub fn padding_length(needle_size: Size, version: Version) -> Size {
    let fixed = if version == VERSION_3 {
        NEEDLE_HEADER_SIZE + NEEDLE_CHECKSUM_SIZE + TIMESTAMP_SIZE
    } else {
        NEEDLE_HEADER_SIZE + NEEDLE_CHECKSUM_SIZE
    };
    let unpadded = fixed as i64 + needle_size.0 as i64;
    Size((NEEDLE_PADDING_SIZE as i64 - unpadded % NEEDLE_PADDING_SIZE as i64) as i32)
}

/// Body length = Size + Checksum + [Timestamp] + Padding.
pub fn needle_body_length(needle_size: Size, version: Version) -> i64 {
    if version == VERSION_3 {
        needle_size.0 as i64
            + NEEDLE_CHECKSUM_SIZE as i64
            + TIMESTAMP_SIZE as i64
            + padding_length(needle_size, version).0 as i64
    } else {
        needle_size.0 as i64
            + NEEDLE_CHECKSUM_SIZE as i64
            + padding_length(needle_size, version).0 as i64
    }
}

/// Total actual size on disk: Header + Body.
pub fn get_actual_size(size: Size, version: Version) -> i64 {
    NEEDLE_HEADER_SIZE as i64 + needle_body_length(size, version)
}

/// Leaves room under the i32 record size for a needle's name, mime, pairs and
/// fixed fields at their largest (Go MaxNeedleDataSize).
pub const MAX_NEEDLE_DATA_SIZE: usize = (1 << 31) - (1 << 20);

/// Refuses needle data a record's i32 size cannot hold (Go checkDataSize).
pub fn check_needle_data_size(n: &Needle) -> Result<(), String> {
    if n.data.len() > MAX_NEEDLE_DATA_SIZE {
        return Err(format!(
            "needle {} has {} data bytes, over the {} a needle can hold",
            n.id,
            n.data.len(),
            MAX_NEEDLE_DATA_SIZE
        ));
    }
    Ok(())
}

/// Refuses a record whose size, with the header, checksum and timestamp around
/// it, overflows the i32 the size is stored in (Go checkRecordSize).
pub fn check_needle_record_size(n: &Needle, version: Version) -> Result<(), String> {
    let mut size: i64 = 0;
    if !n.data.is_empty() {
        size = 4 + n.data.len() as i64 + 1;
        if n.has_name() {
            size += 1 + n.name.len().min(255) as i64;
        }
        if n.has_mime() {
            size += 1 + (n.mime.len() as u8) as i64;
        }
        if n.has_last_modified_date() {
            size += LAST_MODIFIED_BYTES_LENGTH as i64;
        }
        if n.has_ttl() {
            size += TTL_BYTES_LENGTH as i64;
        }
        if n.has_pairs() {
            size += 2 + n.pairs_size as i64;
        }
    }
    let mut fixed = (NEEDLE_HEADER_SIZE + NEEDLE_CHECKSUM_SIZE) as i64;
    if version == VERSION_3 {
        fixed += TIMESTAMP_SIZE as i64;
    }
    if n.data.len() > i32::MAX as usize || fixed + size > i32::MAX as i64 {
        return Err(format!(
            "needle {} has {} data bytes, too many for a record",
            n.id,
            n.data.len()
        ));
    }
    Ok(())
}

/// Validate a wire-supplied needle body size before any `as usize` cast.
/// Rejects negative/deleted sizes and bodies larger than the gRPC max message.
/// Size(0) is allowed: empty/anomalous entries and tombstones read as size 0
/// (actual_size = header+checksum+pad > 0, safe alloc, no wrap).
/// Transport cap only: storage paths must NOT use this cap — see volume.rs
/// guards (a >1GiB stored needle from a high-limit cluster must remain
/// readable/compaction-safe). Keep `get_actual_size` unchanged (it
/// intentionally returns negative for deleted index entries).
pub fn validate_wire_size(size: Size) -> Result<(), String> {
    if size.0 < 0 {
        return Err(format!("invalid needle size {}", size.0));
    }
    // Keep in sync with canonical `GRPC_MAX_MESSAGE_SIZE` in server/grpc_client.rs:10
    // (duplicated here to avoid a storage->server import and prevent drift).
    const WIRE_MAX_NEEDLE_SIZE: i32 = 1 << 30;
    if size.0 > WIRE_MAX_NEEDLE_SIZE {
        return Err(format!(
            "needle size {} exceeds max {}",
            size.0, WIRE_MAX_NEEDLE_SIZE
        ));
    }
    Ok(())
}

/// Read 5 bytes as a u64 (big-endian, zero-padded high bytes).
fn bytes_to_u64_5(bytes: &[u8]) -> u64 {
    assert!(bytes.len() >= 5);
    // The 5 bytes are the LOWER 5 bytes of a big-endian u64.
    // In Go: util.BytesToUint64(bytes[index : index+5]) reads into a uint64
    // Go's BytesToUint64 copies into the LAST 5 bytes of an 8-byte array (big-endian).
    let mut buf = [0u8; 8];
    buf[3..8].copy_from_slice(&bytes[..5]);
    u64::from_be_bytes(buf)
}

/// ETag formatted as Go: hex of big-endian u32 bytes.
pub fn etag_from_checksum(checksum: u32) -> String {
    let bits = checksum.to_be_bytes();
    format!(
        "{:02x}{:02x}{:02x}{:02x}",
        bits[0], bits[1], bits[2], bits[3]
    )
}

// ============================================================================
// FileId
// ============================================================================

/// FileId = VolumeId + NeedleId + Cookie.
/// String format: "<volume_id>,<needle_id_hex><cookie_hex>"
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileId {
    pub volume_id: VolumeId,
    pub key: NeedleId,
    pub cookie: Cookie,
}

impl FileId {
    pub fn new(volume_id: VolumeId, key: NeedleId, cookie: Cookie) -> Self {
        FileId {
            volume_id,
            key,
            cookie,
        }
    }

    /// Parse "volume_id,needle_id_cookie" or "volume_id/needle_id_cookie".
    pub fn parse(s: &str) -> Result<Self, String> {
        let (vid_str, rest) = if let Some(pos) = s.find(',') {
            (&s[..pos], &s[pos + 1..])
        } else if let Some(pos) = s.find('/') {
            (&s[..pos], &s[pos + 1..])
        } else {
            return Err(format!("invalid file id: {}", s));
        };

        let volume_id =
            VolumeId::parse(vid_str).map_err(|e| format!("invalid volume id: {}", e))?;
        let (key, cookie) = parse_needle_id_cookie(rest)?;
        Ok(FileId {
            volume_id,
            key,
            cookie,
        })
    }

    /// Format the needle_id + cookie part as a hex string (stripping leading zeros).
    pub fn needle_id_cookie_string(&self) -> String {
        format_needle_id_cookie(self.key, self.cookie)
    }
}

impl std::fmt::Display for FileId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{},{}", self.volume_id, self.needle_id_cookie_string())
    }
}

/// Format NeedleId + Cookie as hex, stripping leading zero bytes from NeedleId only.
/// Matches Go: a zero key keeps one byte, or the result would be too short to parse.
fn format_needle_id_cookie(key: NeedleId, cookie: Cookie) -> String {
    // Encode 12 bytes: 8 for NeedleId + 4 for Cookie
    let mut bytes = [0u8; 12];
    key.to_bytes(&mut bytes[0..8]);
    cookie.to_bytes(&mut bytes[8..12]);

    let mut nonzero_index = 0;
    while nonzero_index < NEEDLE_ID_SIZE - 1 && bytes[nonzero_index] == 0 {
        nonzero_index += 1;
    }
    hex::encode(&bytes[nonzero_index..])
}

/// Parse "needle_id_cookie_hex" or "needle_id_cookie_hex_delta" into (NeedleId, Cookie).
/// Matches Go's ParsePath + ParseNeedleIdCookie: supports an optional `_delta` suffix
/// where delta is a decimal number added to the NeedleId (used for sub-file addressing).
/// Rejects strings that are too short or too long, and deltas that overflow the needle id.
pub fn parse_needle_id_cookie(s: &str) -> Result<(NeedleId, Cookie), String> {
    // Go ParsePath: check for "_" suffix containing a decimal delta
    let (hex_part, delta) = if let Some(underscore_pos) = s.rfind('_') {
        if underscore_pos > 0 {
            let delta_str = &s[underscore_pos + 1..];
            let d: u64 = delta_str
                .parse()
                .map_err(|e| format!("Parse delta error: {}", e))?;
            (&s[..underscore_pos], Some(d))
        } else {
            (s, None)
        }
    } else {
        (s, None)
    };

    // Every length check and the split below are in BYTES, so a multi-byte
    // character would let `split` land inside one and panic the slice. Hex is
    // ASCII by definition; reject anything else up front, as Go's ParseUint
    // does a step later.
    if !hex_part.is_ascii() {
        return Err("KeyHash must be ASCII hex.".to_string());
    }

    // Go: len(key_hash_string) <= CookieSize*2 => error (must be > 8 hex chars)
    if hex_part.len() <= COOKIE_SIZE * 2 {
        return Err("KeyHash is too short.".to_string());
    }
    // Go: len(key_hash_string) > (NeedleIdSize+CookieSize)*2 => error (must be <= 24 hex chars)
    if hex_part.len() > (NEEDLE_ID_SIZE + COOKIE_SIZE) * 2 {
        return Err("KeyHash is too long.".to_string());
    }

    // Split: last CookieSize*2 hex chars are cookie, rest is needle id
    let split = hex_part.len() - COOKIE_SIZE * 2;
    let needle_id_hex = &hex_part[..split];
    let cookie_hex = &hex_part[split..];

    // Go parses both with strconv.ParseUint, which accepts odd-length hex
    let mut key = NeedleId(
        u64::from_str_radix(needle_id_hex, 16)
            .map_err(|e| format!("Parse needleId error: {}", e))?,
    );
    let cookie = Cookie(
        u32::from_str_radix(cookie_hex, 16).map_err(|e| format!("Parse cookie error: {}", e))?,
    );

    // Apply delta if present (Go: n.Id += Uint64ToNeedleId(d))
    if let Some(d) = delta {
        key = NeedleId(
            key.0
                .checked_add(d)
                .ok_or_else(|| format!("delta {} overflows needle id {:x}", d, key.0))?,
        );
    }

    Ok((key, cookie))
}

// ============================================================================
// Errors
// ============================================================================

/// `Needle::compare_stored` could not tell: the offset holds another record,
/// the read failed or the record is version 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotComparable;

#[derive(Debug, thiserror::Error)]
pub enum NeedleError {
    #[error(
        "size mismatch at offset {offset}: found id={id} size={found:?}, expected size={expected:?}"
    )]
    SizeMismatch {
        offset: i64,
        id: NeedleId,
        found: Size,
        expected: Size,
    },

    #[error("CRC mismatch for needle {needle_id}: got {got:08x}, want {want:08x}")]
    CrcMismatch {
        needle_id: NeedleId,
        got: u32,
        want: u32,
    },

    #[error("needle {id} at {offset} has size {size:?} but no data")]
    NoData {
        offset: i64,
        id: NeedleId,
        size: Size,
    },

    #[error("index out of range ({0})")]
    IndexOutOfRange(u32),

    #[error("needle tail too short")]
    TailTooShort,

    #[error("unsupported version: {0}")]
    UnsupportedVersion(u8),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// A fid whose hex part carries multi-byte UTF-8 must be rejected, not
    /// panic. `split` is a byte offset into `hex_part`; before the ASCII guard
    /// `&hex_part[..split]` could land inside a character. `GET /3,ééééa` is
    /// nine bytes, so it passes the length checks and splits at byte 1 —
    /// halfway through the first `é`. Go's `ParseUint` just errors.
    #[test]
    fn parse_needle_id_cookie_rejects_non_ascii_instead_of_panicking() {
        for s in ["ééééa", "ééééaaaaa", "0123456é9abc", "ééééa_1"] {
            assert!(
                parse_needle_id_cookie(s).is_err(),
                "non-ASCII fid {:?} must be an error",
                s
            );
        }
    }

    /// The ASCII guard must not change any accepted input.
    #[test]
    fn parse_needle_id_cookie_still_accepts_ascii_hex() {
        let (id, cookie) = parse_needle_id_cookie("01637037d6").unwrap();
        assert_eq!(id, NeedleId(0x01));
        assert_eq!(cookie, Cookie(0x637037d6));
    }

    #[test]
    fn test_parse_header() {
        let mut buf = [0u8; NEEDLE_HEADER_SIZE];
        let cookie = Cookie(0xdeadbeef);
        let id = NeedleId(0x123456789abcdef0);
        let size = Size(1024);
        cookie.to_bytes(&mut buf[0..4]);
        id.to_bytes(&mut buf[4..12]);
        size.to_bytes(&mut buf[12..16]);

        let (c, i, s) = Needle::parse_header(&buf);
        assert_eq!(c, cookie);
        assert_eq!(i, id);
        assert_eq!(s, size);
    }

    #[test]
    fn test_needle_write_read_round_trip_v3() {
        let mut n = Needle {
            cookie: Cookie(42),
            id: NeedleId(100),
            data: b"hello world".to_vec(),
            flags: 0,
            ..Needle::default()
        };
        n.set_has_name();
        n.name = b"test.txt".to_vec();
        n.name_size = 8;
        n.set_has_mime();
        n.mime = b"text/plain".to_vec();
        n.mime_size = 10;
        n.set_has_last_modified_date();
        n.last_modified = 1234567890;
        n.set_has_ttl();
        n.ttl = Some(TTL {
            count: 5,
            unit: super::super::ttl::TTL_UNIT_DAY,
        });
        n.append_at_ns = 999999999;

        let bytes = n.write_bytes(VERSION_3);

        // Verify total size matches expected
        let expected_size = get_actual_size(n.size, VERSION_3);
        assert_eq!(bytes.len() as i64, expected_size);

        // Read it back
        let mut n2 = Needle::default();
        n2.read_bytes(&bytes, 0, n.size, VERSION_3).unwrap();

        assert_eq!(n2.cookie, n.cookie);
        assert_eq!(n2.id, n.id);
        assert_eq!(n2.data, n.data);
        assert_eq!(n2.name, n.name);
        assert_eq!(n2.mime, n.mime);
        assert_eq!(n2.last_modified, n.last_modified);
        assert_eq!(n2.ttl, n.ttl);
        assert_eq!(n2.checksum, n.checksum);
        assert_eq!(n2.append_at_ns, n.append_at_ns);
    }

    #[test]
    fn test_needle_write_read_round_trip_v2() {
        let mut n = Needle {
            cookie: Cookie(77),
            id: NeedleId(200),
            data: b"data v2".to_vec(),
            flags: 0,
            ..Needle::default()
        };

        let bytes = n.write_bytes(VERSION_2);
        let expected_size = get_actual_size(n.size, VERSION_2);
        assert_eq!(bytes.len() as i64, expected_size);

        let mut n2 = Needle::default();
        n2.read_bytes(&bytes, 0, n.size, VERSION_2).unwrap();

        assert_eq!(n2.data, n.data);
        assert_eq!(n2.checksum, n.checksum);
    }

    #[test]
    fn test_needle_write_read_round_trip_v1() {
        let mut n = Needle {
            cookie: Cookie(77),
            id: NeedleId(200),
            data: b"data v1".to_vec(),
            ..Needle::default()
        };
        n.set_has_name();
        n.name = b"not stored".to_vec();

        let bytes = n.write_bytes(VERSION_1);
        assert_eq!(n.size, Size(7));
        assert_eq!(bytes.len() as i64, get_actual_size(n.size, VERSION_1));

        let mut n2 = Needle::default();
        n2.read_bytes(&bytes, 0, n.size, VERSION_1).unwrap();

        assert_eq!(n2.data, n.data);
        assert_eq!(n2.checksum, n.checksum);
    }

    #[test]
    fn test_write_bytes_buffer_is_the_record_length() {
        for version in [VERSION_1, VERSION_2, VERSION_3] {
            let mut n = Needle {
                cookie: Cookie(1),
                id: NeedleId(2),
                data: vec![7u8; 1 << 20],
                ..Needle::default()
            };
            n.set_has_name();
            n.name = b"chunk.bin".to_vec();
            n.set_has_last_modified_date();

            let bytes = n.write_bytes(version);
            assert_eq!(bytes.len() as i64, get_actual_size(n.size, version));
            assert_eq!(
                bytes.capacity(),
                bytes.len(),
                "a {} byte record in a buffer of {} bytes",
                bytes.len(),
                bytes.capacity()
            );
        }
    }

    #[test]
    fn test_read_bytes_meta_only_handles_tombstone_v3() {
        let mut tombstone = Needle {
            cookie: Cookie(0x1234abcd),
            id: NeedleId(300),
            append_at_ns: 999_999,
            ..Needle::default()
        };

        let bytes = tombstone.write_bytes(VERSION_3);

        let mut meta = Needle::default();
        meta.read_bytes_meta_only(&bytes, 0, Size(0), VERSION_3)
            .unwrap();

        assert_eq!(meta.cookie, tombstone.cookie);
        assert_eq!(meta.id, tombstone.id);
        assert_eq!(meta.size, Size(0));
        assert_eq!(meta.data_size, 0);
        assert_eq!(meta.append_at_ns, tombstone.append_at_ns);
        assert_eq!(meta.checksum, tombstone.checksum);
    }

    #[test]
    fn test_padding_alignment() {
        // All actual sizes should be multiples of 8
        for size_val in 0..50 {
            let s = Size(size_val);
            let actual_v2 = get_actual_size(s, VERSION_2);
            let actual_v3 = get_actual_size(s, VERSION_3);
            assert_eq!(actual_v2 % 8, 0, "V2 size {} not aligned", size_val);
            assert_eq!(actual_v3 % 8, 0, "V3 size {} not aligned", size_val);
        }
    }

    #[test]
    fn max_needle_data_size_keeps_the_record_size_in_range() {
        let largest_fields = 4
            + 1
            + (1 + 255)
            + (1 + 255)
            + LAST_MODIFIED_BYTES_LENGTH
            + TTL_BYTES_LENGTH
            + (2 + 65535);
        assert!(
            MAX_NEEDLE_DATA_SIZE + largest_fields
                <= i32::MAX as usize - NEEDLE_HEADER_SIZE - NEEDLE_CHECKSUM_SIZE - TIMESTAMP_SIZE
        );

        // One allocation, only ever truncated: growing it would double it.
        let fields = 4 + 1;
        let largest_record =
            i32::MAX as usize - NEEDLE_HEADER_SIZE - NEEDLE_CHECKSUM_SIZE - TIMESTAMP_SIZE - fields;
        let mut n = Needle {
            data: vec![0u8; largest_record + 1],
            ..Needle::default()
        };
        assert!(check_needle_record_size(&n, VERSION_3).is_err());
        assert!(check_needle_record_size(&n, VERSION_2).is_ok());
        n.data.truncate(largest_record);
        assert!(check_needle_record_size(&n, VERSION_3).is_ok());
        n.data.truncate(MAX_NEEDLE_DATA_SIZE + 1);
        assert!(check_needle_data_size(&n).is_err());
        n.data.truncate(MAX_NEEDLE_DATA_SIZE);
        assert!(check_needle_data_size(&n).is_ok());
    }

    #[test]
    fn padding_length_does_not_overflow_on_a_corrupt_size() {
        // A header read from a corrupt or truncated file can carry any i32
        // size. The scanners bound it against the bytes left before sizing a
        // buffer, but on a volume with more than 2 GiB left a size near
        // i32::MAX passes that bound, so the padding arithmetic itself must
        // not overflow. Overflow checks are on in test builds, so an i32 sum
        // here would panic rather than wrap.
        for version in [VERSION_2, VERSION_3] {
            let padding = padding_length(Size(i32::MAX), version).0 as i64;
            assert!((1..=NEEDLE_PADDING_SIZE as i64).contains(&padding));
            assert_eq!(get_actual_size(Size(i32::MAX), version) % 8, 0);
        }
    }

    #[test]
    fn test_file_id_parse() {
        let fid = FileId::parse("3,01637037d6").unwrap();
        assert_eq!(fid.volume_id, VolumeId(3));
        // The hex "01637037d6" is 5 bytes = 0x0163..., padded to 12 bytes
        assert!(!fid.key.is_empty() || !fid.cookie.0 == 0);
    }

    #[test]
    fn test_file_id_round_trip() {
        let fid = FileId::new(VolumeId(5), NeedleId(0x123456), Cookie(0xabcd));
        let s = fid.to_string();
        let fid2 = FileId::parse(&s).unwrap();
        assert_eq!(fid, fid2);
    }

    #[test]
    fn test_needle_id_cookie_format() {
        let s = format_needle_id_cookie(NeedleId(1), Cookie(0x12345678));
        let (key, cookie) = parse_needle_id_cookie(&s).unwrap();
        assert_eq!(key, NeedleId(1));
        assert_eq!(cookie, Cookie(0x12345678));
    }

    #[test]
    fn test_zero_needle_id_round_trip() {
        let fid = FileId::new(VolumeId(9), NeedleId(0), Cookie(0x12345678));
        assert_eq!(fid.to_string(), "9,0012345678");
        assert_eq!(FileId::parse("9,0012345678").unwrap(), fid);
    }

    #[test]
    fn test_parse_rejects_delta_overflow() {
        assert!(parse_needle_id_cookie("ffffffffffffffff00000000_1").is_err());
        let (key, _) = parse_needle_id_cookie("fffffffffffffffe00000000_1").unwrap();
        assert_eq!(key, NeedleId(u64::MAX));
    }

    #[test]
    fn test_parse_odd_length_needle_id() {
        // Go's shell formats purge fids with strconv.FormatUint, which does not
        // pad the needle id hex to an even length.
        let (key, cookie) = parse_needle_id_cookie("100000000").unwrap();
        assert_eq!(key, NeedleId(1));
        assert_eq!(cookie, Cookie(0));

        let fid = FileId::parse("3,12300000000").unwrap();
        assert_eq!(fid.volume_id, VolumeId(3));
        assert_eq!(fid.key, NeedleId(0x123));
        assert_eq!(fid.cookie, Cookie(0));
    }

    #[test]
    fn test_validate_wire_size_boundaries() {
        assert!(validate_wire_size(Size(-100)).is_err());
        assert!(validate_wire_size(Size(-1)).is_err());
        assert!(validate_wire_size(Size(0)).is_ok());
        assert!(validate_wire_size(Size(1024)).is_ok());
        assert!(validate_wire_size(Size(1)).is_ok());
        assert!(validate_wire_size(Size(1 << 30)).is_ok());
        assert!(validate_wire_size(Size((1 << 30) + 1)).is_err());
        assert!(validate_wire_size(Size(i32::MAX)).is_err());
    }

    /// A small deterministic generator, so a failing case can be replayed.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn bytes(&mut self, len: usize) -> Vec<u8> {
            (0..len).map(|_| self.next() as u8).collect()
        }
    }

    fn read_from(file: &[u8]) -> impl FnMut(&mut [u8], u64) -> std::io::Result<()> + '_ {
        |buf, at| {
            let at = at as usize;
            match file.get(at..at + buf.len()) {
                Some(src) => {
                    buf.copy_from_slice(src);
                    Ok(())
                }
                None => Err(std::io::ErrorKind::UnexpectedEof.into()),
            }
        }
    }

    /// The comparison a write of an existing file id makes without
    /// compare_stored: the whole record through read_bytes.
    fn same_as_stored_by_read_bytes(
        n: &Needle,
        file: &[u8],
        offset: usize,
        size: Size,
        version: Version,
    ) -> bool {
        let Some(record) = file.get(offset..offset + get_actual_size(size, version) as usize)
        else {
            return false;
        };
        let mut old = Needle::default();
        old.read_bytes(record, offset as i64, size, version).is_ok()
            && old.cookie == n.cookie
            && old.checksum == n.checksum
            && old.data == n.data
    }

    fn stored_needle(rnd: &mut Lcg, id: u64, data_size: usize) -> Needle {
        let mut n = Needle {
            id: NeedleId(id),
            cookie: Cookie(rnd.next() as u32),
            data: rnd.bytes(data_size),
            ..Needle::default()
        };
        if rnd.below(2) == 0 {
            n.name = format!("file-{id}.bin").into_bytes();
            n.set_has_name();
        }
        if rnd.below(2) == 0 {
            n.mime = b"application/octet-stream".to_vec();
            n.set_has_mime();
        }
        if rnd.below(2) == 0 {
            n.last_modified = 1_700_000_000 + id;
            n.set_has_last_modified_date();
        }
        if rnd.below(2) == 0 {
            n.ttl = Some(TTL::read("3d").unwrap());
            n.set_has_ttl();
        }
        if rnd.below(2) == 0 {
            n.pairs = br#"{"k":"v"}"#.to_vec();
            n.pairs_size = n.pairs.len() as u16;
            n.set_has_pairs();
        }
        n
    }

    /// The write that arrives: same id, and the same or another cookie and data.
    fn arriving_needle(rnd: &mut Lcg, stored: &Needle, variant: usize) -> Needle {
        let mut n = Needle {
            id: stored.id,
            cookie: stored.cookie,
            data: stored.data.clone(),
            ..Needle::default()
        };
        match variant {
            1 => n.cookie = Cookie(n.cookie.0.wrapping_add(1)),
            2 if !n.data.is_empty() => {
                let i = rnd.below(n.data.len());
                n.data[i] ^= 0x40;
            }
            3 => n.data.push(b'x'),
            4 => {
                n.data.pop();
            }
            _ => {}
        }
        n.checksum = CRC::new(&n.data);
        n
    }

    /// compare_stored answers as the read_bytes comparison does for every
    /// record shape and every kind of difference, including stored records
    /// whose data, checksum or trailing fields are damaged or whose end is
    /// cut off, while reading the data through a buffer smaller than it.
    #[test]
    fn test_compare_stored_answers_as_read_bytes() {
        let mut rnd = Lcg(1);
        for version in [VERSION_2, VERSION_3] {
            let mut file = vec![0u8; 8];
            let mut records = Vec::new();
            for i in 0..400u64 {
                let sizes = [0, 1, 999, 1000, 1001, 5000];
                let mut stored = stored_needle(&mut rnd, i + 1, sizes[i as usize % sizes.len()]);
                stored.append_at_ns = 1_700_000_000_000_000_000 + i;
                let offset = file.len();
                file.extend_from_slice(&stored.write_bytes(version));
                records.push((stored, offset));
            }
            // The last record's tail is cut off, as a torn append leaves it.
            let last = records.last().unwrap().1;
            let torn = file.len() - 3;
            for (i, (stored, offset)) in records.iter().enumerate() {
                let size = stored.size; // the record's size, as the needle map holds it
                let data_at = offset + NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE;
                let damage = i % 7;
                match damage {
                    1 if !stored.data.is_empty() => {
                        let at = data_at + rnd.below(stored.data.len());
                        file[at] ^= 0xff;
                    }
                    2 => file[offset + NEEDLE_HEADER_SIZE + size.0 as usize] ^= 0xff,
                    // the flags after the data, which can make the trailing fields overrun
                    3 => file[data_at + stored.data.len()] ^= 0xff,
                    _ => {}
                }
            }
            file.truncate(torn);

            let mut buf = vec![0u8; 1000];
            for (i, (stored, offset)) in records.iter().enumerate() {
                let size = stored.size;
                for variant in 0..=4 {
                    let n = arriving_needle(&mut rnd, stored, variant);
                    let want = same_as_stored_by_read_bytes(&n, &file, *offset, size, version);
                    let got =
                        n.compare_stored(read_from(&file), *offset as u64, size, version, &mut buf);
                    if size.0 < DATA_SIZE_SIZE as i32 {
                        // an empty record holds no data size to read
                        assert_eq!(got.unwrap_err(), NotComparable, "v{} record {i}", version.0);
                        continue;
                    }
                    if *offset == last && variant == 0 {
                        // The torn record cannot be read whole: no answer.
                        assert_eq!(
                            got.unwrap_err(),
                            NotComparable,
                            "v{} torn record",
                            version.0
                        );
                        continue;
                    }
                    let (header, same) = match got {
                        Ok(got) => got,
                        // a torn record that differs early is answered; one
                        // that matches up to the cut is not
                        Err(NotComparable) if *offset == last => continue,
                        Err(e) => panic!("v{} record {i} variant {variant}: {e:?}", version.0),
                    };
                    assert_eq!(
                        same,
                        want,
                        "v{} record {i} ({} bytes) damage {} variant {variant}",
                        version.0,
                        stored.data.len(),
                        i % 7
                    );
                    assert_eq!(
                        (header.id, header.size, header.cookie),
                        (stored.id, size, stored.cookie),
                        "v{} record {i}: stored header",
                        version.0
                    );
                    if same && i % 7 != 3 {
                        assert_eq!(
                            header.has_ttl(),
                            stored.has_ttl(),
                            "record {i}: stored flags"
                        );
                    }
                }
            }
        }
    }

    /// Where the offset holds another record, or the record cannot be read,
    /// the caller has to decide: compare_stored says so instead of answering.
    #[test]
    fn test_compare_stored_refuses_what_it_cannot_compare() {
        let mut rnd = Lcg(2);
        let mut stored = stored_needle(&mut rnd, 7, 300);
        let mut file = vec![0u8; 8];
        file.extend_from_slice(&stored.write_bytes(VERSION_3));
        let (offset, size) = (8u64, stored.size);
        let n = arriving_needle(&mut rnd, &stored, 0);
        let other = Needle {
            id: NeedleId(8),
            ..n.clone()
        };
        let mut buf = vec![0u8; 64];

        let cases = [
            (
                "another id",
                other.compare_stored(read_from(&file), offset, size, VERSION_3, &mut buf),
            ),
            (
                "another size",
                n.compare_stored(
                    read_from(&file),
                    offset,
                    Size(size.0 + 1),
                    VERSION_3,
                    &mut buf,
                ),
            ),
            (
                "version 1",
                n.compare_stored(read_from(&file), offset, size, VERSION_1, &mut buf),
            ),
            (
                "past the end",
                n.compare_stored(
                    read_from(&file),
                    offset + (1 << 20),
                    size,
                    VERSION_3,
                    &mut buf,
                ),
            ),
            (
                "no buffer",
                n.compare_stored(read_from(&file), offset, size, VERSION_3, &mut []),
            ),
            (
                "a failing read",
                n.compare_stored(
                    |_: &mut [u8], _| Err(std::io::Error::other("closed")),
                    offset,
                    size,
                    VERSION_3,
                    &mut buf,
                ),
            ),
        ];
        for (name, got) in cases {
            assert_eq!(got.err(), Some(NotComparable), "{name}");
        }
        let (_, same) = n
            .compare_stored(read_from(&file), offset, size, VERSION_3, &mut buf)
            .unwrap();
        assert!(same, "the record itself");

        // stored_header, for a write that is appended whatever the record
        // holds, refuses the same records and reads only the header of this
        // one.
        let headers = [
            (
                "another id",
                other.stored_header(read_from(&file), offset, size),
            ),
            (
                "another size",
                n.stored_header(read_from(&file), offset, Size(size.0 + 1)),
            ),
            (
                "past the end",
                n.stored_header(read_from(&file), offset + (1 << 20), size),
            ),
            (
                "a failing read",
                n.stored_header(
                    |_: &mut [u8], _| Err(std::io::Error::other("closed")),
                    offset,
                    size,
                ),
            ),
        ];
        for (name, got) in headers {
            assert_eq!(got.err(), Some(NotComparable), "{name} header");
        }
        let header = n.stored_header(read_from(&file), offset, size).unwrap();
        assert_eq!(
            (header.cookie, header.id, header.size),
            (stored.cookie, stored.id, size),
            "the record's header"
        );
    }

    /// A write with another cookie is refused under the locks whatever the
    /// record holds, so only the record's header is read for it.
    #[test]
    fn test_compare_stored_reads_only_the_header_for_another_cookie() {
        let mut rnd = Lcg(3);
        let mut stored = stored_needle(&mut rnd, 9, 4096);
        let mut file = vec![0u8; 8];
        file.extend_from_slice(&stored.write_bytes(VERSION_3));
        let n = arriving_needle(&mut rnd, &stored, 1);
        let mut reads = Vec::new();
        let mut read = read_from(&file);
        let (header, same) = n
            .compare_stored(
                |buf: &mut [u8], at| {
                    reads.push((at, buf.len()));
                    read(buf, at)
                },
                8,
                stored.size,
                VERSION_3,
                &mut [0u8; 1024],
            )
            .unwrap();
        assert!(!same);
        assert_eq!(header.cookie, stored.cookie);
        assert_eq!(
            reads,
            [(8, NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE)],
            "reads of a record with another cookie"
        );
    }
}
