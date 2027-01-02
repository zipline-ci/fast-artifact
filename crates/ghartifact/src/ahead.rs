//! Ranges of a blob asked for all at once, before it is known which of them is needed first.

use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::Scope;

use crate::blob::Blob;
use crate::http::lock;

/// A piece of up to this many bytes is kept once all of it was read, so it may be read again.
const KEPT: usize = 64 << 10;

/// Pieces of a [`Blob`], each asked for on a thread and a connection of its own as soon as this
/// is made.
///
/// A new connection to a far store brings little at first and twice as much with each round trip,
/// so many small pieces are here long before few large ones.
pub struct Ahead<'a> {
    blob: &'a Blob,
    /// In the order of their offsets; none overlaps another.
    pieces: Arc<[Piece]>,
}

/// One piece.
struct Piece {
    offset: u64,
    len: usize,
    /// Set once the bytes are here or failed.
    ended: OnceLock<()>,
    /// The bytes, none once they were let go, and how many of them were not read yet.
    held: Mutex<(io::Result<Vec<u8>>, usize)>,
}

impl<'a> Ahead<'a> {
    /// Asks `blob` for `ranges`, each an offset and a length, in the order of their offsets and
    /// with none overlapping another, on threads of `scope`.
    pub fn start<'scope>(scope: &'scope Scope<'scope, 'a>, blob: &'a Blob, ranges: &[(u64, usize)]) -> Self {
        let piece = |&(offset, len)| Piece { offset, len, ended: OnceLock::new(), held: Mutex::new((Ok(Vec::new()), len)) };
        let pieces: Arc<[Piece]> = ranges.iter().map(piece).collect();
        for index in 0..pieces.len() {
            let pieces = Arc::clone(&pieces);
            scope.spawn(move || {
                let piece = &pieces[index];
                lock(&piece.held).0 = blob.read_range(piece.offset, piece.len);
                let _ = piece.ended.set(());
            });
        }
        Self { blob, pieces }
    }

    /// The `len` bytes at `offset`, exactly: what the pieces hold of them once it is here, and the
    /// rest from the blob.
    pub fn read_range(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let end = offset + len as u64;
        let mut bytes = Vec::with_capacity(len);
        let mut index = self.pieces.partition_point(|piece| piece.offset + piece.len as u64 <= offset);
        while bytes.len() < len {
            let at = offset + bytes.len() as u64;
            let piece = self.pieces.get(index).filter(|piece| piece.offset < end);
            let until = piece.map_or(end, |piece| piece.offset);
            if at < until {
                bytes.extend(self.blob.read_range(at, (until - at) as usize)?);
            }
            if let Some(piece) = piece {
                let from = (at.max(piece.offset) - piece.offset) as usize;
                piece.copy(from..piece.len.min((end - piece.offset) as usize), self.blob, &mut bytes)?;
            }
            index += 1;
        }
        Ok(bytes)
    }
}

impl Piece {
    /// Adds the bytes `part` of the piece to `into`, waiting for them; from `blob` if they were
    /// let go.
    fn copy(&self, part: Range<usize>, blob: &Blob, into: &mut Vec<u8>) -> io::Result<()> {
        self.ended.wait();
        let mut held = lock(&self.held);
        let (read, left) = &mut *held;
        let bytes = match read {
            Ok(bytes) => bytes,
            // Who comes first gets the failure, and it ends the whole read.
            Err(_) => return std::mem::replace(read, Err(io::Error::other("a range read ahead failed"))).map(drop),
        };
        if bytes.is_empty() {
            drop(held);
            into.extend(blob.read_range(self.offset + part.start as u64, part.len())?);
            return Ok(());
        }
        into.extend_from_slice(&bytes[part.clone()]);
        *left = left.saturating_sub(part.len());
        if *left == 0 && self.len > KEPT {
            *bytes = Vec::new();
        }
        Ok(())
    }
}
