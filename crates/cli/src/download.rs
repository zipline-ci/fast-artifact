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
use std::time::Duration;

use ghartifact::{Blob, BlobOptions, Filter, Head, Listing, Resign, Rest, RestConfig, Run, Service};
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

/// Bytes a range connection is worth where a round trip to blob storage takes [`NEAR`] or less:
/// a stream gives 14 to 19 MB/s there, so a connection, which costs about 100 ms to open, pays
/// for itself on about this much. A stream gives less the longer the round trip is.
const BYTES_A_CONNECTION: u64 = 8 << 20;

/// See [`BYTES_A_CONNECTION`].
const NEAR: Duration = Duration::from_millis(20);

/// The most connections one artifact is read on, and all fetched at once where distance adds
/// some: 32 ranges give 200 to 300 MB/s, a runner's link from blob storage.
const MOST_CONNECTIONS: u64 = 32;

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

/// How an artifact of `size` bytes is read where a round trip to blob storage takes `round_trip`:
/// on one connection per 8 MiB, at least 1 and at most 32. Farther than [`NEAR`] a connection
/// carries as much less, down to 1 MiB, and there are more of them while they stay within
/// `share`; a span is then half of what a connection carries, at least 1 MiB.
fn reading(size: u64, round_trip: Duration, share: u64) -> unpack::Options {
    let near = unpack::Options::default();
    let least = size.div_ceil(BYTES_A_CONNECTION).clamp(1, MOST_CONNECTIONS);
    let worth = u128::from(BYTES_A_CONNECTION) * NEAR.as_millis() / round_trip.max(NEAR).as_millis();
    let worth = u64::try_from(worth).unwrap_or(BYTES_A_CONNECTION).max(1 << 20);
    let connections = size.div_ceil(worth).min(share).max(least);
    let span_bytes = (size / connections).max(worth) / 2;
    unpack::Options {
        connections: usize::try_from(connections).unwrap_or(1),
        span_bytes: usize::try_from(span_bytes).unwrap_or(near.span_bytes).clamp(1 << 20, near.span_bytes),
        ..near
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
        let (spare, bytes) = (MOST_CONNECTIONS - batch.len() as u64, batch.iter().map(|planned| planned.artifact.size).sum::<u64>());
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
            connections: MOST_CONNECTIONS as usize,
            retry: self.tuning.storage,
            silence: self.tuning.silence,
            user_agent: self.user_agent.clone(),
        };
        let blob = Blob::new(url, resign, &options);
        // The first request brings a small artifact whole and a larger zip's end, which is read
        // before the rest, and tells how far the store is.
        let whole = listed <= unpack::Options::default().span_bytes as u64;
        let first = if whole { listed } else { unpack::TAIL_LEN as u64 };
        let head = blob.head(listed - first, first)?;
        let ranges = BlobRanges { blob: &blob, head };
        let options = reading(head.size, head.round_trip, share);
        if !self.saves_raw_payloads {
            return Ok(hex(&unpack::unpack(&ranges, Path::new(dir), options)?.digest.0));
        }
        let content_type = head.content_type.as_deref().unwrap_or_default();
        let mime = content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
        let zip = unpack::is_zip(content_type, &path);
        let disposition = head.content_disposition.as_deref().unwrap_or_default();
        let file_name = unpack::raw_name(disposition);
        self.lines.debug(format!(
            "Content-Type: {content_type}, mimeType: {mime}, urlEndsWithZip: {}, isZip: {zip}, skipDecompress: {}",
            path.to_ascii_lowercase().ends_with(".zip"),
            self.skip_decompress
        ));
        self.lines.debug(format!("Content-Disposition: {disposition}, fileName: {}", file_name.as_deref().unwrap_or("artifact")));
        let digest = if zip && !self.skip_decompress {
            unpack::unpack(&ranges, Path::new(dir), options)?.digest
        } else {
            let file = js::join(dir, &file_name?);
            self.lines.info(format!("Downloading raw file (non-zip) to: {file}"));
            unpack::save(&ranges, Path::new(&file), options)?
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
    blob: &'a Blob,
    head: &'a Head,
}

impl unpack::Ranges for BlobRanges<'_> {
    fn len(&self) -> u64 {
        self.head.size
    }

    fn read_range(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let at = offset.checked_sub(self.head.offset).and_then(|at| usize::try_from(at).ok());
        match at.and_then(|at| self.head.bytes.get(at..at + len)) {
            Some(bytes) => Ok(bytes.to_vec()),
            None => self.blob.read_range(offset, len),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connections_grow_with_the_size_and_the_distance_up_to_32() {
        let mib = 1 << 20;
        let sizes = [0, 1, 8 * mib, 8 * mib + 1, 42 * mib, 100 * mib, 256 * mib, 10_000 * mib];
        let picked = |millis, share| {
            sizes.map(|size| reading(size, Duration::from_millis(millis), share)).map(|read| (read.connections, read.span_bytes >> 18))
        };
        assert_eq!(picked(1, 32), [1, 1, 1, 2, 6, 13, 32, 32].map(|connections| (connections, 16)));
        assert_eq!(picked(100, 32), [(1, 4), (1, 4), (6, 4), (6, 4), (27, 4), (32, 6), (32, 16), (32, 16)]);
        assert_eq!(picked(20, 32), picked(1, 32));
        assert_eq!(picked(30, 32).map(|read| read.0), [1, 1, 2, 2, 8, 19, 32, 32]);
        assert_eq!(picked(10_000, 32)[2], (8, 4), "never under 1 MiB a connection");
        // Beside others an artifact keeps to its share, but reads on no fewer than it would near.
        assert_eq!(picked(100, 8).map(|read| read.0), [1, 1, 6, 6, 8, 13, 32, 32]);
    }

    #[test]
    fn urls_lose_their_query_and_give_their_path() {
        let url = "https://blob.example/c/a%20b.ZIP?sv=1&sig=x#f";
        assert_eq!(scrub(url), "https://blob.example/c/a%20b.ZIP");
        assert_eq!(url_path(url), "/c/a%20b.ZIP");
        assert_eq!(url_path("https://blob.example?sig=x"), "/");
    }
}
