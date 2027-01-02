//! `fast-artifact download`: `actions/download-artifact` v8, or the release the command is
//! named, from the step's environment.
//!
//! The selection and its lines follow the stock action: one artifact by `name`, some by
//! `artifact-ids`, or the run's newest of each name kept to `pattern`; from this run through the
//! artifact service, or with a `github-token` from any run through the REST API. A service
//! download signs each artifact's URL for it as listed, and one by `name` also finds an artifact
//! finalized just before, which the listing may not hold yet. Artifacts are
//! fetched five at a time, as the stock action awaits them, or fifteen small ones, and all are
//! fetched also after one fails, as the stock action's downloads go on; each is read on parallel
//! ranges of its signed URL and unpacked as the ranges arrive, or saved as it is when it is not
//! a zip or `skip-decompress` is on. Its SHA-256 is checked against the listed digest as
//! `digest-mismatch` says.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::thread;

use ghartifact::{Ahead, Blob, BlobOptions, Filter, Head, Listing, Resign, Rest, RestConfig, Run, Service};
use inputs::download::{self as stock, Artifact, DownloadInputs, Planned, Query};
use inputs::js;

use crate::Error;
use crate::context::{self, Context, Lines, Tuning};

/// Artifacts fetched at once, as the stock action awaits them.
const PARALLEL_DOWNLOADS: usize = 5;

/// Artifacts fetched at once when each is under [`SMALL`]: three groups of
/// [`PARALLEL_DOWNLOADS`].
const SMALL_DOWNLOADS: usize = 3 * PARALLEL_DOWNLOADS;

/// Bytes under which an artifact is small.
const SMALL: u64 = 1 << 20;

/// The fewest bytes asked for on a connection: what the store sends on a new one before it waits
/// for a round trip, and then twice as much with each.
const LEAST_PIECE: u64 = 24 << 10;

/// The most bytes asked for ahead on a connection, so what the connections hold stays bounded.
const MOST_PIECE: u64 = 2 << 20;

/// The connections all artifacts fetched at once are read on, shared out by their sizes.
const CONNECTIONS: u64 = 128;

/// The most connections an artifact is read on for the sake of a quick start.
const MOST_AT_START: u64 = 64;

/// Bytes an artifact has a connection for within its share, whatever a quick start needs: a stream
/// from a far store gives some 5 MB/s, and a runner's link takes 100 MB/s and more.
const BYTES_IN_SHARE: u64 = 3 << 19;

/// Bytes an artifact has a connection for beyond its share, up to [`MOST_BEYOND`], so several
/// large ones at once are no slower for being together.
const BYTES_BEYOND: u64 = 8 << 20;

/// See [`BYTES_BEYOND`].
const MOST_BEYOND: u64 = 32;

/// Runs the download; a failure is written as the stock action writes it.
pub fn run(cx: &Context) {
    if let Err(error) = download(cx) {
        cx.lines.fail(format!("Unable to download artifact(s): {}", error.text()));
    }
}

/// What in the step keeps the download, as a named release, from giving that release's result,
/// if anything; it is asked before anything is done: a `pattern` that picks the artifacts with
/// syntax fast-artifact refuses or past the most patterns its braces expand to (the stock action
/// matches it, or hangs on a brace sequence with a step of 0), or a `~` in `path` without
/// `HOME` (the stock action reads the user's password entry). Inputs that do not read fail as
/// the stock action fails, so they are covered.
pub fn uncovered(cx: &Context) -> Option<String> {
    let path = inputs::workflow::get_input(cx.env, "path", "", false).unwrap_or_default();
    if path.starts_with('~') && cx.var("HOME").is_empty() {
        return Some("a `~` in the path input with no HOME set".to_owned());
    }
    DownloadInputs::read(cx.env, &cx.cwd, cx.behaviour).ok().and_then(|inputs| inputs.pattern_uncovered())
}

/// How an artifact is read.
#[derive(Debug, PartialEq, Eq)]
struct Reading {
    /// Connections.
    connections: usize,
    /// The ranges asked for at once, before the zip's directory is known, each an offset and a
    /// length: the artifact from its start in a like piece for each connection, and the rest of
    /// the zip's end.
    ahead: Vec<(u64, usize)>,
    /// The range whose answer also tells what the blob is: the artifact's last bytes.
    end: (u64, u64),
    /// Bytes a span the files are unpacked from holds at most.
    span: usize,
}

/// How an artifact of `size` bytes is read on `share` connections, or as many more as its size
/// calls for.
fn reading(size: u64, share: u64) -> Reading {
    let start = size.div_ceil(LEAST_PIECE).min(MOST_AT_START);
    let beyond = size.div_ceil(BYTES_BEYOND).min(MOST_BEYOND);
    let connections = size.div_ceil(BYTES_IN_SHARE).max(start).min(share).max(beyond).max(1);
    let end = size.saturating_sub(LEAST_PIECE);
    // The zip's end, where its directory is, is read first: it has pieces of its own.
    let directory = size.saturating_sub(unpack::TAIL_LEN as u64);
    let last = (end - directory).div_ceil(LEAST_PIECE);
    let pieces = connections.saturating_sub(1 + last).max(1);
    let piece = directory.div_ceil(pieces).clamp(LEAST_PIECE, MOST_PIECE);
    let cut = |from: u64, until: u64, piece: u64| {
        (from..until).step_by(piece as usize).map(move |start| (start, piece.min(until - start) as usize))
    };
    Reading {
        connections: connections as usize,
        ahead: cut(0, directory, piece).take(pieces as usize).chain(cut(directory, end, LEAST_PIECE)).collect(),
        end: (end, size - end),
        span: piece.max(1 << 20) as usize,
    }
}

/// Where artifacts are listed and their download URLs signed.
enum Source {
    /// This run's, through the artifact service.
    Service {
        /// The client.
        service: Arc<Service>,
        /// Every artifact listed, by id: its URL is signed under the run and job it names.
        listed: HashMap<i64, ghartifact::Artifact>,
    },
    /// Any run's, through the REST API with a token.
    Rest {
        /// The client.
        rest: Arc<Rest>,
        /// The run.
        run: Run,
    },
}

impl Source {
    /// The artifacts named `name`; from the service also one finalized just before, which its
    /// listing may not hold yet ([`Service::find`]).
    fn by_name(&mut self, name: &str) -> Result<Vec<Artifact>, Error> {
        Ok(match self {
            Self::Service { service, listed } => kept(listed, service.find(name)?),
            Self::Rest { rest, run } => rest.by_name(run, name)?.into_iter().map(listed_rest).collect(),
        })
    }

    /// Every artifact of the run; a REST listing reads as `listing` says.
    fn all(&mut self, listing: Listing) -> Result<Vec<Artifact>, Error> {
        Ok(match self {
            Self::Service { service, listed } => kept(listed, service.list(&Filter::All)?),
            Self::Rest { rest, run } => rest.list(run, listing)?.into_iter().map(listed_rest).collect(),
        })
    }
}

/// `found`, each kept in `listed` by its id.
fn kept(listed: &mut HashMap<i64, ghartifact::Artifact>, found: Vec<ghartifact::Artifact>) -> Vec<Artifact> {
    found
        .into_iter()
        .map(|artifact| {
            let id = i64::try_from(artifact.id).unwrap_or(i64::MAX);
            let planned = Artifact { name: artifact.name.clone(), id, size: artifact.size, digest: artifact.digest.clone() };
            listed.insert(id, artifact);
            planned
        })
        .collect()
}

fn listed_rest(artifact: ghartifact::RestArtifact) -> Artifact {
    let id = i64::try_from(artifact.id).unwrap_or(i64::MAX);
    Artifact { name: artifact.name, id, size: artifact.size, digest: artifact.digest }
}

fn download(cx: &Context) -> Result<(), Error> {
    let max_count = if cx.behaviour.reads_max_artifact_count() { Some(context::max_artifact_count(cx.env)?) } else { None };
    let listing = match max_count {
        Some(max_count) if cx.behaviour.lists_every_page() => Listing::UpTo(max_count),
        _ => Listing::LastPageSkipped,
    };
    let inputs = DownloadInputs::read(cx.env, &cx.cwd, cx.behaviour)?;
    cx.lines.debug(format!("Resolved path is {}", inputs.path));
    let mut log = Vec::new();
    let query = stock::query(&inputs, &mut log);
    cx.lines.all(&log);
    let query = query?;
    cx.client_check(if matches!(query, Query::ByName(_)) { "Get Artifact" } else { "Listing Artifacts" })?;
    let mut source = source(cx, &inputs)?;
    let listed = match &query {
        Query::ByName(name) => source.by_name(name)?,
        Query::ByIds(_) | Query::All => {
            let mut log = Vec::new();
            let newest = stock::latest(source.all(listing)?, &mut log);
            cx.lines.all(&log);
            newest
        }
    };
    let mut log = Vec::new();
    let plan = stock::select(&inputs, &query, listed, &mut log);
    cx.lines.all(&log);
    let plan = plan?;
    let fetcher = Fetcher {
        source: &source,
        lines: &cx.lines,
        tuning: cx.tuning,
        user_agent: cx.user_agent(),
        skip_decompress: inputs.skip_decompress,
        saves_raw_payloads: cx.behaviour.saves_raw_payloads(),
    };
    let mut mismatched = Vec::new();
    // The stock action starts every download at once and awaits them five at a time: a failure
    // ends its step, and the downloads it started go on to their end. So every group is fetched,
    // and the first failure fails the step once all are done; from the group that failed on, no
    // digest is checked, as the stock action checks none past its failure.
    let mut failure = None;
    let mut left = &plan[..];
    while !left.is_empty() {
        let small = left.iter().take(SMALL_DOWNLOADS).all(|planned| planned.artifact.size < SMALL);
        let (batch, rest) = left.split_at(left.len().min(if small { SMALL_DOWNLOADS } else { PARALLEL_DOWNLOADS }));
        left = rest;
        // Every artifact gets a connection, and the others in proportion to its size.
        let (spare, bytes) = (CONNECTIONS - batch.len() as u64, batch.iter().map(|planned| planned.artifact.size).sum::<u64>());
        let share = |planned: &Planned| 1 + spare * planned.artifact.size / bytes.max(1);
        let mut outcomes: Vec<Result<bool, Error>> = thread::scope(|scope| {
            let running: Vec<_> = batch.iter().map(|planned| scope.spawn(|| fetcher.fetch(planned, share(planned)))).collect();
            running.into_iter().map(|handle| handle.join().unwrap_or(Err(Error::Panicked))).collect()
        });
        for chunk in batch.chunks(PARALLEL_DOWNLOADS) {
            let outcomes = match outcomes.drain(..chunk.len()).collect::<Result<Vec<bool>, Error>>() {
                Ok(outcomes) if failure.is_none() => outcomes,
                Ok(_) => continue,
                Err(error) => {
                    failure.get_or_insert(error);
                    continue;
                }
            };
            for (planned, mismatch) in chunk.iter().zip(outcomes) {
                if mismatch {
                    mismatched.push(planned.artifact.name.clone());
                    if let Some(line) = inputs.digest_mismatch.line(&planned.artifact.name) {
                        cx.lines.emit(&line);
                    }
                }
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    if let Some(error) = inputs.digest_mismatch.failure(&mismatched) {
        return Err(error.into());
    }
    let [total, finished] = stock::finished(plan.len());
    cx.lines.emit(&total);
    cx.set_output("download-path", &inputs.path)?;
    cx.lines.emit(&finished);
    Ok(())
}

/// The artifact service, or with a token the REST API at `GITHUB_API_URL`.
fn source(cx: &Context, inputs: &DownloadInputs) -> Result<Source, Error> {
    let Some(find) = &inputs.find_by else {
        return Ok(Source::Service { service: cx.service()?, listed: HashMap::new() });
    };
    let api_url = cx.env.var("GITHUB_API_URL").filter(|url| !url.is_empty()).unwrap_or_else(|| "https://api.github.com".to_owned());
    let rest = Rest::new(RestConfig {
        api_url,
        token: find.token.clone(),
        user_agent: cx.user_agent(),
        retry: cx.tuning.rest,
        silence: cx.tuning.silence,
        log: cx.lines.log(),
    });
    let run = Run { owner: find.owner.clone(), repo: find.repo.clone(), run_id: find.run_id };
    Ok(Source::Rest { rest: Arc::new(rest), run })
}

/// What every artifact's download shares.
struct Fetcher<'a> {
    source: &'a Source,
    lines: &'a Lines,
    tuning: Tuning,
    user_agent: String,
    skip_decompress: bool,
    /// Whether an artifact that is not a zip is saved as it is; else every artifact is unzipped.
    saves_raw_payloads: bool,
}

impl Fetcher<'_> {
    /// `downloadArtifactInternal` or `downloadArtifactPublic`: one artifact into its directory;
    /// answers whether its digest is not the listed one. `share` is as in [`reading`].
    fn fetch(&self, planned: &Planned, share: u64) -> Result<bool, Error> {
        let dir = planned.path.as_str();
        make_dir(self.lines, dir)?;
        let (url, resign) = self.signed(&planned.artifact)?;
        self.lines.info(format!("Redirecting to blob download url: {}", scrub(&url)));
        self.lines.info(format!("Starting download of artifact to: {dir}"));
        let sha256_hex = self.extract(url, resign, dir, (planned.artifact.size, share)).map_err(Error::Extract)?;
        self.lines.info(format!("SHA256 digest of downloaded artifact is {sha256_hex}"));
        self.lines.info("Artifact download completed successfully.");
        let expected = planned.artifact.digest.as_deref();
        let mismatch = stock::digest_mismatched(expected, &sha256_hex);
        if mismatch {
            self.lines.debug(format!("Computed digest: sha256:{sha256_hex}"));
            self.lines.debug(format!("Expected digest: {}", expected.unwrap_or_default()));
        }
        Ok(mismatch)
    }

    /// A signed download URL of `planned`, and how to sign a new one. From the service it is
    /// signed for the artifact as this download listed it, not listed again by id.
    fn signed(&self, planned: &Artifact) -> Result<(String, Resign), Error> {
        let id = u64::try_from(planned.id).unwrap_or_default();
        match self.source {
            Source::Service { service, listed } => {
                let artifact = listed.get(&planned.id).cloned().ok_or(Error::Unlisted(id))?;
                let url = service.signed_url_of(&artifact)?;
                let service = Arc::clone(service);
                Ok((url, Box::new(move || service.signed_url_of(&artifact))))
            }
            Source::Rest { rest, run } => {
                self.lines.info(format!("Downloading artifact '{id}' from '{}/{}'", run.owner, run.repo));
                let url = rest.download_url(run, id)?;
                let (rest, run) = (Arc::clone(rest), run.clone());
                Ok((url, Box::new(move || rest.download_url(&run, id))))
            }
        }
    }

    /// Reads the blob at `url`, listed as `listed` bytes, into `dir`, unpacked when the stock
    /// download unpacks it; answers the SHA-256 of its bytes in hex.
    fn extract(
        &self,
        url: String,
        resign: Resign,
        dir: &str,
        (listed, share): (u64, u64),
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let path = url_path(&url).to_owned();
        let options = BlobOptions {
            connections: CONNECTIONS as usize,
            retry: self.tuning.storage,
            silence: self.tuning.silence,
            user_agent: self.user_agent.clone(),
        };
        let blob = Blob::new(url, resign, &options);
        let reading = reading(listed, share);
        thread::scope(|scope| {
            let ahead = Ahead::start(scope, &blob, &reading.ahead);
            let head = blob.head(reading.end.0, reading.end.1)?;
            // An artifact that is not as long as listed is read by what its head says.
            let ahead = if head.size == listed { ahead } else { Ahead::start(scope, &blob, &[]) };
            let options = unpack::Options { connections: reading.connections, span_bytes: reading.span, ..unpack::Options::default() };
            self.write(&path, dir, &BlobRanges { ahead, head }, options)
        })
    }

    /// Writes the blob `ranges` reads, whose URL has the path `path`, into `dir`, as
    /// [`Fetcher::extract`] says.
    fn write(
        &self,
        path: &str,
        dir: &str,
        ranges: &BlobRanges<'_>,
        options: unpack::Options,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let head = ranges.head;
        if !self.saves_raw_payloads {
            return Ok(hex(&unpack::unpack(ranges, Path::new(dir), options)?.digest.0));
        }
        let content_type = head.content_type.as_deref().unwrap_or_default();
        let mime = content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
        let zip = unpack::is_zip(content_type, path);
        let disposition = head.content_disposition.as_deref().unwrap_or_default();
        let file_name = unpack::raw_name(disposition);
        self.lines.debug(format!(
            "Content-Type: {content_type}, mimeType: {mime}, urlEndsWithZip: {}, isZip: {zip}, skipDecompress: {}",
            path.to_ascii_lowercase().ends_with(".zip"),
            self.skip_decompress
        ));
        self.lines.debug(format!("Content-Disposition: {disposition}, fileName: {}", file_name.as_deref().unwrap_or("artifact")));
        let digest = if zip && !self.skip_decompress {
            unpack::unpack(ranges, Path::new(dir), options)?.digest
        } else {
            let file = js::join(dir, &file_name?);
            self.lines.info(format!("Downloading raw file (non-zip) to: {file}"));
            unpack::save(ranges, Path::new(&file), options)?
        };
        Ok(hex(&digest.0))
    }
}

/// `bytes` in lower-case hex.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `resolveOrCreateDirectory`: makes `dir` if it is missing.
fn make_dir(lines: &Lines, dir: &str) -> Result<(), Error> {
    if fs::exists(dir).map_err(|source| inputs::Error::Fs { op: "access", path: dir.to_owned(), source })? {
        lines.debug(format!("Artifact destination folder already exists: {dir}"));
        return Ok(());
    }
    lines.debug(format!("Artifact destination folder does not exist, creating: {dir}"));
    fs::create_dir_all(dir).map_err(|source| inputs::Error::Fs { op: "mkdir", path: dir.to_owned(), source })?;
    Ok(())
}

/// `url` without its query and fragment, as `scrubQueryParameters` prints it.
fn scrub(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or(url)
}

/// The path of an absolute URL, `/` when it has none.
fn url_path(url: &str) -> &str {
    let rest = scrub(url).split_once("://").map_or(url, |(_, rest)| rest);
    rest.find('/').map_or("/", |at| &rest[at..])
}

/// A [`Blob`] read by [`unpack`].
struct BlobRanges<'a> {
    ahead: Ahead<'a>,
    head: &'a Head,
}

impl unpack::Ranges for BlobRanges<'_> {
    fn len(&self) -> u64 {
        self.head.size
    }

    fn read_range(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let end = &self.head.bytes;
        // What lies in the head's bytes comes from them: `before` bytes do not.
        let before = usize::try_from(self.head.offset.saturating_sub(offset)).unwrap_or(usize::MAX).min(len);
        let from = usize::try_from(offset.saturating_sub(self.head.offset)).unwrap_or(usize::MAX);
        let Some(last) = from.checked_add(len - before).and_then(|until| end.get(from..until)) else {
            return self.ahead.read_range(offset, len);
        };
        let mut bytes = self.ahead.read_range(offset, before)?;
        bytes.extend_from_slice(last);
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_artifact_is_asked_for_at_once_in_a_piece_for_each_connection() {
        let (kib, mib) = (1 << 10, 1 << 20);
        let whole = |reading: &Reading| {
            let mut at = 0;
            for &(offset, len) in &reading.ahead {
                assert_eq!(offset, at, "no gap and no byte twice");
                at += len as u64;
            }
            at == reading.end.0
        };
        let read = reading(0, 64);
        assert_eq!((read.connections, read.ahead.len(), read.end), (1, 0, (0, 0)));
        let read = reading(20 * kib, 64);
        assert_eq!((read.connections, read.ahead.len(), read.end), (1, 0, (0, 20 * kib)));
        let read = reading(40 * kib, 64);
        assert_eq!((read.connections, &read.ahead[..], read.end), (2, &[(0, 16 << 10)][..], (16 * kib, 24 * kib)));
        let read = reading(mib, 128);
        assert_eq!((read.connections, read.ahead.len(), read.ahead[0].1), (43, 42, 24 << 10));
        assert!(whole(&read));
        let read = reading(20 * mib, 128);
        assert_eq!((read.connections, read.ahead.len(), read.ahead[0].1 >> 10, read.span), (64, 63, 334, 1 << 20));
        assert!(whole(&read));
        let read = reading(1000 * mib, 128);
        assert_eq!((read.connections, read.ahead.len(), read.ahead[124], read.span), (128, 127, (124 * 2 * mib, 2 << 20), 2 << 20));
        let directory = 1000 * mib - unpack::TAIL_LEN as u64;
        assert_eq!(read.ahead[125], (directory, 24 << 10), "the zip's end comes as soon as its start");
        let connections = |size, share| reading(size, share).connections;
        assert_eq!(connections(100 * mib, 128), 67);
        assert_eq!(connections(300 * mib, 25), 32, "beside others a large one is read on more than its share");
        assert_eq!(connections(90 * mib, 25), 25);
        assert_eq!(connections(mib, 4), 4);
    }

    #[test]
    fn urls_lose_their_query_and_give_their_path() {
        let url = "https://blob.example/c/a%20b.ZIP?sv=1&sig=x#f";
        assert_eq!(scrub(url), "https://blob.example/c/a%20b.ZIP");
        assert_eq!(url_path(url), "/c/a%20b.ZIP");
        assert_eq!(url_path("https://blob.example?sig=x"), "/");
    }
}
