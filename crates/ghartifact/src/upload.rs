//! Bytes written to a signed upload URL as Azure block blob blocks, on many connections.
//!
//! A new connection carries little at first and twice as much with each round trip, so what waits
//! to be sent is shared out among the free connections: many small blocks are at a far store
//! before few large ones. A blob of few bytes is sent whole in one request, which needs no block
//! list committed after it.
//!
//! A block's request that runs long by the recent blocks' times is raced by another on a
//! connection of its own, and the first to succeed sends the block: one stalled connection does
//! not hold the upload. So is one whose answer is silent too long once its body is written
//! ([`UploadOptions::silence`] and the time the body took to write), which also frees a first
//! block, before there are recent times. A wait for an answer is never given up: when every
//! request of a block is silent the upload waits, and only a [`Control`] ends it. A request
//! that fails, or on which no byte is written or no connection made for the silence, is a
//! failed try, tried again by the retry rules.
//! Sending a block twice is safe: a block id names its bytes until the list is committed, and a
//! whole blob sent twice is the same blob.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};
use ureq::Agent;

use crate::Error;
use crate::blob::{HEDGE_AFTER, RACERS, WINDOW, expected};
use crate::http::{self, Put, PutFailure, Retry, STORAGE_VERSION, lock, with_query};
use crate::line::{Block, Cut, Line};

/// How a [`BlockUpload`] cuts and sends.
#[derive(Clone, Debug)]
pub struct UploadOptions {
    /// The most bytes a block holds, and the bytes between two calls of
    /// [`UploadOptions::progress`].
    pub block_size: usize,
    /// The fewest bytes a block holds; the last block holds what is left.
    pub least_block: usize,
    /// The most bytes a blob sent whole, in one request, holds.
    pub whole: usize,
    /// Blocks sent at once, each on its own connection.
    pub connections: usize,
    /// The blob store the URL will name, as `https://<host>`, when that is known before the URL
    /// is: connections to it are opened while the URL is waited for. Another store only costs them.
    pub store: Option<String>,
    /// Blocks of the most bytes waiting for a connection before `write` waits too.
    pub queue: usize,
    /// The blob's content type, set when the block list is committed.
    pub content_type: String,
    /// How a failed block or commit is tried again.
    pub retry: Retry,
    /// How long a block request may go without connecting or writing a byte before it is a
    /// failed try, and how long its answer may be silent, past the time its body took to
    /// write, before another request races it; as [`crate::STALL_TIMEOUT`].
    pub silence: Duration,
    /// The `User-Agent` header.
    pub user_agent: String,
    /// Told the bytes sent so far.
    pub progress: Option<Progress>,
}

/// Called with the bytes sent so far each time another [`UploadOptions::block_size`] of them is
/// sent and once all are: the counts the Azure storage SDK's `onProgress` hears of a blob it sends
/// in blocks of that size, in order. Calls never overlap, and the count only grows.
#[derive(Clone)]
pub struct Progress(pub Arc<dyn Fn(u64) + Send + Sync>);

impl std::fmt::Debug for Progress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Progress")
    }
}

impl Default for UploadOptions {
    fn default() -> Self {
        Self {
            block_size: 8 << 20,
            least_block: 44 << 10,
            whole: 132 << 10,
            connections: CONNECTIONS,
            store: None,
            queue: 8,
            content_type: "application/zip".to_owned(),
            retry: Retry::default(),
            silence: http::STALL_TIMEOUT,
            user_agent: crate::user_agent(None),
            progress: None,
        }
    }
}

/// Blocks sent at once where nothing else is asked for.
pub const CONNECTIONS: usize = 16;

/// What was uploaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Uploaded {
    /// Bytes in the blob.
    pub size: u64,
    /// The SHA-256 of the blob's bytes.
    pub sha256: [u8; 32],
    /// Blocks it was sent in, 1 when it was sent whole.
    pub blocks: u64,
    /// Times a block was sent again because a request for it ran long or its answer was silent.
    pub raced: u64,
}

impl Uploaded {
    /// The SHA-256 in lower-case hex, as the service takes it.
    pub fn sha256_hex(&self) -> String {
        self.sha256.iter().map(|b| format!("{b:02x}")).collect()
    }
}

/// What the writer and the sending threads share.
#[derive(Default)]
struct Shared {
    /// The bytes written and not yet sent.
    line: Mutex<Line>,
    /// Signalled when a block may be cut from the line, the line ended or the upload stopped.
    block: Condvar,
    /// Signalled when the line got shorter or the upload stopped.
    room: Condvar,
    /// The agents connected to the store ahead, each for the first block of one sender.
    connected: Mutex<Vec<Agent>>,
    /// Set once a block failed or the upload was dropped: later blocks are not sent.
    stop: AtomicBool,
    /// The first block's failure.
    failure: Mutex<Option<Error>>,
    /// Bytes sent so far.
    sent: Mutex<u64>,
    /// The time and bytes of each recent block request that succeeded.
    recent: Mutex<VecDeque<(Duration, usize)>>,
    /// Signalled when a block request ends.
    wake: Condvar,
    /// Times a block was sent again because a request for it ran long or its answer was silent.
    raced: AtomicU64,
}

/// The requests racing in one try to send a block.
struct Race {
    /// The block's URL.
    url: Arc<str>,
    block: Arc<Vec<u8>>,
    /// The blob's content type when the block is the whole blob.
    whole: Option<Arc<str>>,
    /// Set once the race is won or given up: a request still writing its body stops.
    over: AtomicBool,
    /// Each request started, in the order started.
    racers: Mutex<Vec<Racer>>,
}

/// One request of a [`Race`].
struct Racer {
    /// When its answer counts as silent: set once its body is written.
    silent_at: Option<Instant>,
    /// How it ended, once it did: a failure comes with whether it is worth another try.
    outcome: Option<Result<(), PutFailure>>,
    /// The agent it runs on, shut down when it loses the race while still running.
    agent: Agent,
}

impl Shared {
    /// Stops the upload with `error`, unless an earlier failure stopped it.
    fn fail(&self, error: Error) {
        lock(&self.failure).get_or_insert(error);
        self.halt();
    }

    /// Sets [`Shared::stop`] and wakes the writer and every sender.
    fn halt(&self) {
        self.stop.store(true, Ordering::SeqCst);
        // Each lock is taken so that none checks `stop` before and waits after the signal.
        drop(lock(&self.line));
        self.block.notify_all();
        self.room.notify_all();
        drop(lock(&self.recent));
        self.wake.notify_all();
    }

    /// Changes the line for every sender to look at again.
    fn change(&self, change: impl FnOnce(&mut Line)) {
        change(&mut lock(&self.line));
        self.block.notify_all();
    }

    /// Waits until another connection is to be opened ahead, and says so, or until it is too late.
    fn ahead(&self, cut: Cut) -> bool {
        let mut line = lock(&self.line);
        while line.url.is_none() && !line.over() && !self.stop.load(Ordering::SeqCst) {
            if line.wants(cut) {
                line.ahead += 1;
                return true;
            }
            line = self.block.wait(line).unwrap_or_else(|e| e.into_inner());
        }
        false
    }

    /// The next block and the URL of its blob, waiting for it; `None` once there is none left or
    /// the upload stopped.
    fn next(&self, cut: Cut) -> Option<(Arc<str>, Block)> {
        let mut line = lock(&self.line);
        line.free += 1;
        let next = loop {
            if self.stop.load(Ordering::SeqCst) || line.over() {
                break None;
            }
            if let Some(block) = line.take(cut) {
                break line.url.clone().map(|url| (url, block));
            }
            line = self.block.wait(line).unwrap_or_else(|e| e.into_inner());
        };
        line.free -= 1;
        self.room.notify_one();
        if line.next(cut).is_some() {
            self.block.notify_one();
        }
        next
    }

    /// Records the outcome of request `index` of `race` and wakes every waiting sender.
    fn finished(&self, (race, index): (&Race, usize), outcome: Result<(), PutFailure>, took: Duration) {
        let mut recent = lock(&self.recent);
        if outcome.is_ok() {
            if recent.len() == WINDOW {
                recent.pop_front();
            }
            recent.push_back((took, race.block.len()));
        }
        if let Some(racer) = lock(&race.racers).get_mut(index) {
            racer.outcome = Some(outcome);
        }
        drop(recent);
        self.wake.notify_all();
    }

    /// Records when the answer of request `index` of `race` counts as silent and wakes every
    /// waiting sender.
    fn written(&self, (race, index): (&Race, usize), silent_at: Instant) {
        let recent = lock(&self.recent);
        if let Some(racer) = lock(&race.racers).get_mut(index) {
            racer.silent_at = Some(silent_at);
        }
        drop(recent);
        self.wake.notify_all();
    }

    /// Counts a block of `len` bytes sent and tells `progress` of each `step` bytes reached,
    /// under the count's lock so the calls come one at a time and in order.
    fn sent(&self, len: usize, step: u64, progress: Option<&Progress>) {
        let mut sent = lock(&self.sent);
        let told = *sent / step;
        *sent += len as u64;
        if let Some(progress) = progress {
            (told + 1..=*sent / step).for_each(|steps| (progress.0)(steps * step));
        }
    }
}

/// A blob written through [`Write`], sent as Azure block blob blocks while the caller writes.
///
/// Bytes are cut into blocks of [`UploadOptions::least_block`] to [`UploadOptions::block_size`],
/// as many wait for each free one of [`UploadOptions::connections`] threads, and sent as the Azure
/// storage SDK's `uploadStream` sends them (`PUT <url>&comp=block&blockid=<id>`).
/// [`BlockUpload::finish`] commits the block list. A blob of up to [`UploadOptions::whole`] bytes
/// is sent in one request instead (`PUT <url>`). Besides the blocks being sent at most
/// [`UploadOptions::queue`] blocks' bytes are held: `write` waits while there is no room. The
/// SHA-256 is taken on the writer's thread as bytes arrive. [`UploadOptions::progress`] hears the
/// bytes sent.
pub struct BlockUpload {
    agent: Agent,
    options: UploadOptions,
    cut: Cut,
    size: u64,
    hash: Sha256,
    /// Starts every block id of this upload.
    prefix: String,
    threads: Vec<JoinHandle<Option<Agent>>>,
    shared: Arc<Shared>,
}

impl BlockUpload {
    /// An upload to the signed blob URL `url`.
    pub fn new(url: &str, options: UploadOptions) -> Result<Self, Error> {
        let upload = Self::unopened(options)?;
        upload.control().open(url);
        Ok(upload)
    }

    /// An upload whose bytes may be written before its URL is known: nothing is sent until
    /// [`Control::open`] names it.
    pub fn unopened(options: UploadOptions) -> Result<Self, Error> {
        let agent = http::agent(&options.user_agent, 1, options.silence);
        let cut = Cut { most: options.block_size.max(1), least: options.least_block, whole: options.whole };
        let mut upload = Self {
            agent,
            size: 0,
            hash: Sha256::new(),
            prefix: block_prefix(),
            threads: Vec::new(),
            shared: Arc::new(Shared::default()),
            cut,
            options,
        };
        if upload.options.store.is_some() {
            lock(&upload.shared.line).most_ahead = upload.options.connections.max(1);
        }
        let lookup = http::Lookup::default();
        for index in 0..upload.options.connections.max(1) {
            let sending = Sending {
                own: lookup.of(&http::sending_agent(&upload.options.user_agent, upload.options.silence)),
                lookup: lookup.clone(),
                store: upload.options.store.clone(),
                cut,
                content_type: Arc::from(upload.options.content_type.as_str()),
                prefix: upload.prefix.clone(),
                retry: upload.options.retry,
                silence: upload.options.silence,
                progress: upload.options.progress.clone(),
                shared: Arc::clone(&upload.shared),
            };
            let spawned = thread::Builder::new().name(format!("block-upload-{index}")).spawn(move || sending.run());
            // The threads started end as the upload is dropped.
            upload.threads.push(spawned.map_err(|_| Error::Thread("could not start"))?);
        }
        Ok(upload)
    }

    /// A handle that opens or stops this upload from another thread.
    pub fn control(&self) -> Control {
        Control(Arc::clone(&self.shared))
    }

    /// Full blocks waiting for a sending thread, not yet being sent.
    pub fn waiting(&self) -> usize {
        lock(&self.shared.line).len() / self.cut.most
    }

    /// Stops sending and commits nothing; the block failure that stopped the upload, if one did.
    pub fn abort(mut self) -> Option<Error> {
        self.shared.halt();
        self.close().err()
    }

    /// Says that everything is written, so the last bytes need not wait for
    /// [`BlockUpload::finish`]. Nothing may be written after it.
    pub fn end(&mut self) {
        self.shared.change(|line| line.closed = true);
    }

    /// Sends what is left, waits for every block and commits the block list.
    pub fn finish(mut self) -> Result<Uploaded, Error> {
        self.end();
        let warm = self.close()?;
        if let Some(progress) = self.options.progress.as_ref().filter(|_| !self.size.is_multiple_of(self.cut.most as u64)) {
            (progress.0)(self.size);
        }
        let (url, blocks, whole) = {
            let line = lock(&self.shared.line);
            (line.url.clone().unwrap_or_default(), line.blocks, line.whole)
        };
        if !whole {
            self.commit(&url, blocks, warm.as_ref().unwrap_or(&self.agent))?;
        }
        Ok(Uploaded {
            size: self.size,
            sha256: std::mem::take(&mut self.hash).finalize().into(),
            blocks,
            raced: self.shared.raced.load(Ordering::SeqCst),
        })
    }

    /// Commits the list of the blocks sent, `blocks` of them, to the blob at `url` on `agent`.
    fn commit(&self, url: &str, blocks: u64, agent: &Agent) -> Result<(), Error> {
        let mut list = String::from(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><BlockList>"#);
        for index in 0..blocks {
            list.push_str("<Latest>");
            list.push_str(&block_id(&self.prefix, index));
            list.push_str("</Latest>");
        }
        list.push_str("</BlockList>");
        let url = with_query(url, "comp=blocklist");
        let headers = [
            ("Content-Type", "application/xml"),
            ("x-ms-version", STORAGE_VERSION),
            ("x-ms-blob-content-type", self.options.content_type.as_str()),
        ];
        let commit = Put { action: "committing the block list to", url: &url, body: list.as_bytes(), headers: &headers };
        http::put(agent, &commit, &self.options.retry, self.options.silence)
    }

    /// Waits for the sending threads to end: the connections of one that sent its last block, if
    /// one did, or the first block failure.
    fn close(&mut self) -> Result<Option<Agent>, Error> {
        let mut panicked = false;
        let mut warm = None;
        for handle in self.threads.drain(..) {
            match handle.join() {
                Ok(agent) => warm = warm.or(agent),
                Err(_) => panicked = true,
            }
        }
        if panicked {
            return Err(Error::Thread("panicked"));
        }
        lock(&self.shared.failure).take().map_or(Ok(warm), Err)
    }

    /// The failure that stops writing, as an I/O error.
    fn check(&self) -> io::Result<()> {
        if !self.shared.stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        let reason = lock(&self.shared.failure).as_ref().map(ToString::to_string);
        Err(io::Error::other(reason.unwrap_or_else(|| "the upload stopped".to_owned())))
    }
}

impl Write for BlockUpload {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let most = self.options.queue.max(1) * self.cut.most;
        let mut line = lock(&self.shared.line);
        while line.len() >= most && !self.shared.stop.load(Ordering::SeqCst) {
            line = self.shared.room.wait(line).unwrap_or_else(|e| e.into_inner());
        }
        self.check()?;
        let take = (most - line.len()).min(buf.len());
        line.push(&buf[..take]);
        if line.wants(self.cut) {
            self.shared.block.notify_all();
        } else if line.next(self.cut).is_some() {
            self.shared.block.notify_one();
        }
        drop(line);
        self.hash.update(&buf[..take]);
        self.size += take as u64;
        Ok(take)
    }

    /// Does nothing: bytes are sent as connections are free, the last ones by
    /// [`BlockUpload::finish`].
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for BlockUpload {
    /// An upload dropped before [`BlockUpload::finish`] sends nothing more and commits nothing.
    fn drop(&mut self) {
        if !self.threads.is_empty() {
            self.shared.halt();
            // A dropped upload has no caller left to tell.
            let _ = self.close();
        }
    }
}

/// Opens or stops a [`BlockUpload`] from another thread.
#[derive(Clone)]
pub struct Control(Arc<Shared>);

impl std::fmt::Debug for Control {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Control")
    }
}

impl Control {
    /// Names the signed blob URL the upload goes to: what was written is sent from now on.
    pub fn open(&self, url: &str) {
        self.0.change(|line| line.url = Some(Arc::from(url)));
    }

    /// Stops the upload with `error`, unless a failure stopped it first: no block is sent after,
    /// the senders stop waiting on their requests, and writing, [`BlockUpload::finish`] and
    /// [`BlockUpload::abort`] answer the error given.
    pub fn stop(&self, error: Error) {
        self.0.fail(error);
    }
}

/// One sending thread's part.
struct Sending {
    /// The connection its first request for a block runs on; a new one once a request on it
    /// lost a race still running.
    own: Agent,
    /// Where the senders look the store up.
    lookup: http::Lookup,
    /// As [`UploadOptions::store`].
    store: Option<String>,
    cut: Cut,
    /// The blob's content type, which the request of a whole blob sets.
    content_type: Arc<str>,
    prefix: String,
    retry: Retry,
    silence: Duration,
    progress: Option<Progress>,
    shared: Arc<Shared>,
}

impl Sending {
    /// Sends blocks until there are no more or the upload stops; its connections, if the last
    /// block went out on them.
    fn run(mut self) -> Option<Agent> {
        if let Some(store) = self.store.as_ref().filter(|_| self.shared.ahead(self.cut)) {
            let agent = http::connected(&self.own, store, &self.lookup);
            lock(&self.shared.connected).push(agent);
        }
        let mut warm = false;
        let mut first = true;
        while let Some((blob, Block { index, bytes })) = self.shared.next(self.cut) {
            if std::mem::take(&mut first) {
                self.own = lock(&self.shared.connected).pop().unwrap_or(self.own);
            }
            let len = bytes.len();
            let (url, whole) = match index {
                Some(index) => {
                    let id = percent(&block_id(&self.prefix, index));
                    (Arc::from(with_query(&blob, &format!("comp=block&blockid={id}"))), None)
                }
                None => (blob, Some(Arc::clone(&self.content_type))),
            };
            let sent = self.send(&url, &Arc::new(bytes), whole);
            warm = sent.is_ok();
            match sent {
                Ok(()) => self.shared.sent(len, self.cut.most as u64, self.progress.as_ref()),
                Err(error) => self.shared.fail(error),
            }
        }
        warm.then_some(self.own)
    }

    /// Sends `block` to `url`, as the blob of content type `whole` when it is all of it, trying
    /// again by the retry rules on what the Azure storage SDK retries: connection failures, 500
    /// and 503. Each retry opens a connection of its own.
    fn send(&mut self, url: &Arc<str>, block: &Arc<Vec<u8>>, whole: Option<Arc<str>>) -> Result<(), Error> {
        let mut failed = 0;
        loop {
            let race = Arc::new(Race {
                url: Arc::clone(url),
                block: Arc::clone(block),
                whole: whole.clone(),
                over: AtomicBool::new(false),
                racers: Mutex::new(Vec::new()),
            });
            let own = failed == 0;
            let agent = if own { self.own.clone() } else { http::fresh(&self.own) };
            let tried = self.race(&race, agent);
            if self.end(&race) && own {
                self.own = http::fresh(&self.own);
            }
            let Err(failure) = tried else { return Ok(()) };
            let (again, error) = *failure;
            failed += 1;
            if !again || failed >= self.retry.tries || self.shared.stop.load(Ordering::SeqCst) {
                return Err(error);
            }
            thread::sleep(self.retry.wait(failed));
        }
    }

    /// One try: a request on `agent`, and another on a connection of its own each time the
    /// newest one runs long by the recent blocks' times, or every one still running has written
    /// its body and its answer is silent past its time. The first request to succeed sends the
    /// block; the try fails when every request it started did, with the first one's failure.
    /// With [`RACERS`] started and all silent it waits for one to end, or for a stop.
    fn race(&self, race: &Arc<Race>, agent: Agent) -> Result<(), PutFailure> {
        self.launch(race, agent);
        let mut last = Instant::now();
        let mut held = lock(&self.shared.recent);
        loop {
            let (launched, silent) = {
                let mut racers = lock(&race.racers);
                if racers.iter().any(|racer| matches!(racer.outcome, Some(Ok(())))) {
                    return Ok(());
                }
                if racers.iter().all(|racer| racer.outcome.is_some()) {
                    let first = racers.iter_mut().find_map(|racer| racer.outcome.take());
                    return first.unwrap_or_else(|| Err(Box::new((false, Error::Thread("started no request")))));
                }
                let running = racers.iter().filter(|racer| racer.outcome.is_none());
                let silent = running.map(|racer| racer.silent_at).collect::<Option<Vec<Instant>>>().and_then(|at| at.into_iter().max());
                (racers.len(), silent)
            };
            if self.shared.stop.load(Ordering::SeqCst) {
                return Err(Box::new((false, Error::Thread("stopped"))));
            }
            let long = expected(&held, race.block.len()).map(|e| last + e * HEDGE_AFTER);
            let due = if launched < RACERS { long.into_iter().chain(silent).min() } else { None };
            match due {
                Some(due) if Instant::now() >= due => {
                    drop(held);
                    self.launch(race, http::fresh(&self.own));
                    self.shared.raced.fetch_add(1, Ordering::SeqCst);
                    last = Instant::now();
                    held = lock(&self.shared.recent);
                }
                Some(due) => {
                    let wait = due.saturating_duration_since(Instant::now());
                    held = self.shared.wake.wait_timeout(held, wait).unwrap_or_else(|e| e.into_inner()).0;
                }
                None => held = self.shared.wake.wait(held).unwrap_or_else(|e| e.into_inner()),
            }
        }
    }

    /// Ends `race`: a request still writing stops, and one still waiting for its answer has its
    /// connection shut. Whether the first request was still running.
    fn end(&self, race: &Race) -> bool {
        race.over.store(true, Ordering::SeqCst);
        let racers = lock(&race.racers);
        for racer in racers.iter().filter(|racer| racer.outcome.is_none()) {
            racer.agent.clone().shutdown();
        }
        racers.first().is_some_and(|racer| racer.outcome.is_none())
    }

    /// Starts one request of `race` on its own thread, on `agent`'s connections; its outcome
    /// joins the race's.
    fn launch(&self, race: &Arc<Race>, agent: Agent) {
        let index = {
            let mut racers = lock(&race.racers);
            racers.push(Racer { silent_at: None, outcome: None, agent: agent.clone() });
            racers.len() - 1
        };
        let mut body =
            Body { shared: Arc::clone(&self.shared), race: Arc::clone(race), index, silence: self.silence, sent: 0, began: None };
        let spawned = thread::Builder::new().name("block-put".into()).spawn(move || {
            let start = Instant::now();
            let race = Arc::clone(&body.race);
            let mut headers = vec![("Content-Type", "application/octet-stream"), ("x-ms-version", STORAGE_VERSION)];
            if let Some(content_type) = &race.whole {
                headers.extend([("x-ms-blob-type", "BlockBlob"), ("x-ms-blob-content-type", &**content_type)]);
            }
            let put = Put { action: "uploading a block to", url: &race.url, body: &race.block, headers: &headers };
            let outcome = http::put_once_from(&agent, &put, &mut body);
            body.shared.finished((&race, index), outcome, start.elapsed());
        });
        if spawned.is_err() {
            self.shared.finished((race, index), Err(Box::new((false, Error::Thread("could not start")))), Duration::ZERO);
        }
    }
}

/// A block request's body as it is written: it hands its last byte on its own, once every other
/// byte was written, and then sets when the request's answer counts as silent: the silence and
/// the time the body took to write, from then. It ends the request once its race is over.
struct Body {
    shared: Arc<Shared>,
    race: Arc<Race>,
    /// The request's place in its race.
    index: usize,
    silence: Duration,
    /// Bytes handed on so far.
    sent: usize,
    /// When the first bytes were asked for.
    began: Option<Instant>,
}

impl Read for Body {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.race.over.load(Ordering::SeqCst) || self.shared.stop.load(Ordering::SeqCst) {
            return Err(io::Error::other("the block's race is over"));
        }
        let block = &self.race.block;
        let now = Instant::now();
        let began = *self.began.get_or_insert(now);
        let last = block.len().saturating_sub(1);
        let end = if self.sent < last { last } else { block.len() };
        let take = (end - self.sent).min(buf.len());
        if take > 0 && self.sent >= last {
            let took = now.duration_since(began);
            self.shared.written((&self.race, self.index), now + self.silence + took);
        }
        buf[..take].copy_from_slice(&block[self.sent..self.sent + take]);
        self.sent += take;
        Ok(take)
    }
}

/// A random UUID, the block id prefix the Azure storage SDK uses.
fn block_prefix() -> String {
    let high = http::random();
    let low = http::random();
    let high = (high & !0xf000) | 0x4000;
    let low = (low & !(0b11 << 62)) | (0b10 << 62);
    format!("{:08x}-{:04x}-{:04x}-{:04x}-{:012x}", high >> 32, (high >> 16) & 0xffff, high & 0xffff, low >> 48, low & 0xffff_ffff_ffff)
}

/// Block `index`'s id: the prefix and the index padded to 48 characters, in base64, as the Azure
/// storage SDK's `generateBlockID` makes it.
pub(crate) fn block_id(prefix: &str, index: u64) -> String {
    let width = 48usize.saturating_sub(prefix.len());
    STANDARD.encode(format!("{prefix}{index:0width$}"))
}

/// `text` with the characters base64 uses that a query may not hold escaped.
fn percent(text: &str) -> String {
    text.replace('+', "%2B").replace('/', "%2F").replace('=', "%3D")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_ids_match_the_azure_sdk_shape() {
        let prefix = block_prefix();
        assert_eq!(prefix.len(), 36);
        assert_eq!(&prefix[14..15], "4");
        let id = block_id(&prefix, 7);
        assert_eq!(id.len(), 64);
        let raw = STANDARD.decode(&id).unwrap();
        assert_eq!(&raw[36..], b"000000000007");
        assert_ne!(block_prefix(), prefix);
    }
}
