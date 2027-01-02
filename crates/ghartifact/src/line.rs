//! The bytes of an upload between the writer and the senders, and how they are cut into blocks.

use std::collections::VecDeque;
use std::sync::Arc;

/// Blocks of the most bytes that blocks of fewer bytes may take the place of: the store takes
/// 50 000 blocks a blob, so past this many blocks' worth each one holds the most.
const SMALL_UNTIL: u64 = 128;

/// While more may be written a block holds at least this share of the most: bytes come as fast as
/// they are made then, and smaller blocks would only be more requests.
const OPEN_SHARE: usize = 8;

/// How bytes are cut into blocks.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Cut {
    /// The most bytes a block holds.
    pub most: usize,
    /// The fewest bytes a block holds, the last one aside.
    pub least: usize,
    /// The most bytes a blob sent in one request holds.
    pub whole: usize,
}

/// What one request sends.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Block {
    /// Its place in the block list; `None` when it is the whole blob.
    pub index: Option<u64>,
    /// Its bytes.
    pub bytes: Vec<u8>,
}

/// The bytes written and not yet taken by a sender.
#[derive(Debug, Default)]
pub(crate) struct Line {
    /// The signed URL of the blob, once it is known: no block is cut before.
    pub url: Option<Arc<str>>,
    /// Nothing more is written.
    pub closed: bool,
    /// Senders waiting for a block.
    pub free: usize,
    /// The most connections opened ahead, before the URL is known.
    pub most_ahead: usize,
    /// Connections opened ahead.
    pub ahead: usize,
    /// Blocks cut.
    pub blocks: u64,
    /// The one block cut is the whole blob.
    pub whole: bool,
    /// What was written, in order.
    pieces: VecDeque<Vec<u8>>,
    /// Bytes of the first piece already cut.
    used: usize,
    /// Bytes written and not yet cut.
    len: usize,
    /// Bytes cut.
    gone: u64,
}

impl Line {
    /// Bytes waiting.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Adds `bytes`.
    pub fn push(&mut self, bytes: &[u8]) {
        self.len += bytes.len();
        match self.pieces.back_mut() {
            Some(last) if last.capacity() - last.len() >= bytes.len() => last.extend_from_slice(bytes),
            _ => {
                let mut piece = Vec::with_capacity(bytes.len().max(64 << 10));
                piece.extend_from_slice(bytes);
                self.pieces.push_back(piece);
            }
        }
    }

    /// Whether a sender has no more to wait for.
    pub fn over(&self) -> bool {
        self.closed && self.len == 0
    }

    /// Whether another connection is to be opened ahead: one for each block the bytes waiting make.
    pub fn wants(&self, cut: Cut) -> bool {
        let blocks = match self.len {
            len if !self.closed => len / (cut.whole + 1),
            len if len <= cut.whole => len.min(1),
            len => len.div_ceil(cut.least.max(1)),
        };
        self.url.is_none() && self.ahead < blocks.min(self.most_ahead)
    }

    /// The bytes the next block holds, if it can be cut now: what waits is shared out alike among
    /// the free senders, in the bounds of `cut`.
    pub fn next(&self, cut: Cut) -> Option<usize> {
        if self.url.is_none() || self.len == 0 {
            return None;
        }
        if self.closed && self.blocks == 0 && self.len <= cut.whole {
            return Some(self.len);
        }
        let least = if self.gone >= SMALL_UNTIL * cut.most as u64 {
            cut.most
        } else if self.closed {
            cut.least
        } else {
            // Nor is a blob cut that may yet go whole.
            cut.least.max(cut.most / OPEN_SHARE).max(cut.whole + 1)
        };
        let share = self.len.div_ceil(self.free.max(1)).clamp(least.min(cut.most), cut.most);
        if self.closed { Some(share.min(self.len)) } else { Some(share).filter(|share| *share <= self.len) }
    }

    /// Cuts the next block, if it can be cut now.
    pub fn take(&mut self, cut: Cut) -> Option<Block> {
        let len = self.next(cut)?;
        self.whole = self.closed && self.blocks == 0 && self.len <= cut.whole;
        let mut bytes = Vec::with_capacity(len);
        while let Some(piece) = self.pieces.front().filter(|_| bytes.len() < len) {
            let end = piece.len().min(self.used + len - bytes.len());
            bytes.extend_from_slice(&piece[self.used..end]);
            self.used = end;
            if end == piece.len() {
                self.pieces.pop_front();
                self.used = 0;
            }
        }
        let index = (!self.whole).then_some(self.blocks);
        self.len -= len;
        self.gone += len as u64;
        self.blocks += 1;
        Some(Block { index, bytes })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CUT: Cut = Cut { most: 8 << 20, least: 44 << 10, whole: 132 << 10 };

    /// The sizes of the blocks `free` senders cut of `len` bytes, all written before the first.
    fn cuts(len: usize, free: usize) -> Vec<usize> {
        let mut line = Line { url: Some("blob".into()), closed: true, free, ..Line::default() };
        let data: Vec<u8> = (0..len).map(|i| (i * 7 + i / 251) as u8).collect();
        data.chunks(100_000).for_each(|piece| line.push(piece));
        let mut sizes = Vec::new();
        let mut read = Vec::new();
        while let Some(block) = line.take(CUT) {
            assert_eq!(block.index, (len > CUT.whole).then_some(sizes.len() as u64));
            sizes.push(block.bytes.len());
            read.extend(block.bytes);
            line.free = line.free.saturating_sub(1);
        }
        assert_eq!(read, data);
        assert!(line.over());
        sizes
    }

    #[test]
    fn what_waits_is_shared_out_among_the_free_senders() {
        assert_eq!(cuts(0, 16), [0; 0]);
        assert_eq!(cuts(CUT.whole, 16), [CUT.whole], "few bytes go in one request");
        assert_eq!(cuts(CUT.whole + 1, 16), [CUT.least, CUT.least, CUT.least, 1]);
        assert_eq!(cuts(16 << 20, 16), [1 << 20; 16]);
        assert_eq!(cuts(20 << 20, 2), [8 << 20, 8 << 20, 4 << 20], "never more than the most");
    }

    #[test]
    fn a_connection_is_opened_ahead_for_each_block_that_waits() {
        let opened = |len: usize, closed: bool| {
            let mut line = Line { most_ahead: 16, closed, ..Line::default() };
            line.push(&vec![1; len]);
            while line.wants(CUT) {
                line.ahead += 1;
            }
            line.ahead
        };
        assert_eq!([0, 1, CUT.whole, CUT.whole + 1, 1 << 20].map(|len| opened(len, true)), [0, 1, 1, 4, 16]);
        assert_eq!([CUT.whole, CUT.whole + 1, 1 << 20, 8 << 20].map(|len| opened(len, false)), [0, 1, 7, 16]);
    }

    #[test]
    fn nothing_is_cut_before_the_url_and_little_is_waited_on_while_more_may_come() {
        let mut line = Line { free: 4, ..Line::default() };
        line.push(&vec![1; 2 << 20]);
        assert_eq!(line.take(CUT), None);
        line.url = Some("blob".into());
        assert_eq!(line.take(CUT).unwrap().bytes.len(), 1 << 20);
        line.push(&[1]);
        assert_eq!(line.take(CUT).unwrap().bytes.len(), 1 << 20);
        assert_eq!(line.take(CUT), None);
        line.gone = SMALL_UNTIL * CUT.most as u64;
        line.push(&vec![1; 4 << 20]);
        assert_eq!(line.take(CUT), None, "far into a large blob every block is full");
        line.closed = true;
        assert_eq!(line.take(CUT), Some(Block { index: Some(2), bytes: vec![1; (4 << 20) + 1] }));
        assert!(line.over());
    }
}
