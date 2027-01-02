//! `fast-artifact upload`: `actions/upload-artifact` v7, or the release the command is named,
//! from the step's environment.
//!
//! The work and its lines follow the stock action and the `@actions/artifact` client it calls:
//! the inputs (bad soft ones fail the step and the upload goes on), the search, what to do when
//! nothing is found, a best-effort delete with `overwrite`, the name and root checks, the
//! retention, `CreateArtifact`, the bytes to blob storage, `FinalizeArtifact`, then the outputs
//! `artifact-id`, `artifact-digest` and `artifact-url`. The difference is how the bytes are made
//! and sent: a zip is packed on every core straight into blocks sent on several connections, and
//! an unzipped file is streamed the same way.

use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Instant;

use ghartifact::{BlockUpload, Progress, Service, UploadOptions};
use inputs::upload::{self as stock, UploadInputs};
use inputs::{Log, SearchOptions, SearchResult, js, retention, zip};

use crate::Error;
use crate::context::{self, Context};
use crate::stall::{self, Watchdog};

/// Bytes of input a pack chunk holds, and bytes read at a time from an unzipped file.
pub const CHUNK: usize = 4 << 20;

/// The blob content type an upload that is not typed gives its zip.
const UNTYPED_CONTENT_TYPE: &str = "zip";

/// What in the step keeps the upload, as a named release, from giving that release's result, if
/// anything; it is asked before anything is done: a `compression-level` zlib refuses (the stock
/// action creates the artifact before it fails), an expiry past what a date holds (the stock
/// action sends an invalid date), a `~` in `path` without `HOME` (the stock action reads the
/// user's password entry), or no `GITHUB_REPOSITORY` (the stock action reads the event payload).
/// Inputs that do not read fail as the stock action fails, so they are covered.
pub fn uncovered(cx: &Context) -> Option<String> {
    let Ok(inputs) = UploadInputs::read(cx.env, cx.behaviour) else { return None };
    if let Err(error) = inputs.zlib_level() {
        return Some(format!("a compression-level zlib refuses ({error})"));
    }
    let expiry = retention::expiration(inputs.retention_days, retention::max_retention_days(cx.env), (cx.now_ms)());
    if let Err(error) = expiry {
        return Some(format!("a retention-days past what a date holds ({error})"));
    }
    let home_needed = inputs.path.lines().any(|line| js::trim(line).trim_start_matches('!').starts_with('~'));
    if home_needed && cx.var("HOME").is_empty() {
        return Some("a `~` in the path input with no HOME set".to_owned());
    }
    if cx.var("GITHUB_REPOSITORY").is_empty() {
        return Some("no GITHUB_REPOSITORY set".to_owned());
    }
    None
}

/// Runs the upload; a failure is written as the stock action writes it.
pub fn run(cx: &Context) {
    if let Err(error) = upload(cx) {
        cx.lines.fail(error.text());
    }
}

/// The libdeflate level for the stock `compression-level` (zlib's 0 to 9).
///
/// 0 stays 0, stored. Any other level runs one higher: libdeflate's level `L + 1` makes a zip
/// no larger than zlib's level `L` makes of the same files, and makes it faster. At the default
/// 6, libdeflate's 7 measured 5 to 9 times faster than the stock action on four cores, and 0.7
/// to 10 percent smaller.
pub fn libdeflate_level(zlib_level: u8) -> u8 {
    if zlib_level == 0 { 0 } else { zlib_level + 1 }
}

/// Upload connections, and the line saying why, from `ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY` as
/// `getConcurrency` reads it on a machine of `cpus`: a number of at least 1, held to 32, or to
/// 16 a CPU up to 300 past four CPUs. Unset, it is [`ghartifact::CONNECTIONS`].
pub fn upload_connections(value: &str, cpus: usize) -> Result<(usize, Option<String>), Error> {
    if value.is_empty() {
        return Ok((ghartifact::CONNECTIONS, None));
    }
    let cap = if cpus > 4 { (16 * cpus).min(300) } else { 32 };
    let asked = js::parse_int(value, None)
        .filter(|asked| *asked >= 1.0)
        .ok_or_else(|| Error::Stock("Invalid value set for ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY env variable".to_owned()))?;
    let asked = usize::try_from(js::to_i64(asked)).unwrap_or(usize::MAX);
    if asked < cap {
        return Ok((asked, Some("Set concurrency based on the value set in ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY.".to_owned())));
    }
    Ok((
        cap,
        Some(format!(
            "ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY is higher than the cap of {cap} based on the number of cpus. Set it to the maximum value allowed."
        )),
    ))
}

/// The cores to pack on.
fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

fn upload(cx: &Context) -> Result<(), Error> {
    if cx.behaviour.reads_max_artifact_count() {
        context::max_artifact_count(cx.env)?;
    }
    let inputs = UploadInputs::read(cx.env, cx.behaviour)?;
    for failure in &inputs.failures {
        cx.lines.fail(failure.clone());
    }
    let options = SearchOptions { include_hidden_files: inputs.include_hidden_files, cwd: cx.cwd.clone(), home: cx.var("HOME") };
    let found = inputs::search(&inputs.path, &options)?;
    cx.lines.all(&found.log);
    let (log, go_on) = stock::search_outcome(&inputs, &found);
    cx.lines.all(&log);
    if !go_on {
        return Ok(());
    }
    if inputs.overwrite {
        delete_if_exists(cx, &inputs.name);
    }
    let done = upload_artifact(cx, &inputs, &found)?;
    cx.lines.info(format!(
        "Artifact {} has been successfully uploaded! Final size is {} bytes. Artifact ID is {}",
        inputs.name, done.size, done.id
    ));
    cx.set_output("artifact-id", &done.id.to_string())?;
    cx.set_output("artifact-digest", &done.sha256_hex)?;
    let url = stock::artifact_url(cx.env, i64::try_from(done.id).unwrap_or(i64::MAX))?;
    cx.lines.info(format!("Artifact download URL: {url}"));
    cx.set_output("artifact-url", &url)
}

/// `deleteArtifactIfExists`: deletes the newest artifact `name` of the run; a failure is only
/// a debug line.
fn delete_if_exists(cx: &Context, name: &str) {
    let deleted = cx.client_check("Delete Artifact").and_then(|()| cx.service()).and_then(|service| Ok(service.delete(name)?));
    match deleted {
        Ok(_) => {}
        Err(Error::Service(ghartifact::Error::NotFound(_))) => cx.lines.debug(format!("Skipping deletion of '{name}', it does not exist")),
        Err(error) => cx.lines.debug(format!("Unable to delete artifact: {}", error.text())),
    }
}

/// What was uploaded and finalized.
struct Done {
    size: u64,
    sha256_hex: String,
    id: u64,
}

/// `uploadArtifact` of `@actions/artifact`: checks, create, upload, finalize.
fn upload_artifact(cx: &Context, inputs: &UploadInputs, found: &SearchResult) -> Result<Done, Error> {
    cx.client_check("Artifact upload")?;
    let name = stock::artifact_name(inputs, found);
    let file_name = stock::artifact_file_name(inputs, found);
    if !inputs.archive && found.files_to_upload.first().is_none_or(|file| !std::path::Path::new(file).exists()) {
        return Err(Error::Stock(format!("No files were found to upload: {}", found.files_to_upload.join(", "))));
    }
    zip::validate_artifact_name(&name)?;
    cx.lines.info("Artifact name is valid!");
    zip::validate_root_directory(&found.root_directory)?;
    cx.lines.info("Root directory input is valid!");
    let entries = if inputs.archive { pack_entries(found)? } else { Vec::new() };
    let zlib_level = inputs.zlib_level()?;
    let typed = cx.behaviour.typed_upload();
    let mime_type = ghartifact::mime_type(&file_name);
    let content_type = if typed { mime_type } else { UNTYPED_CONTENT_TYPE };
    let service = cx.service()?;
    let expiry = retention::expiration(inputs.retention_days, retention::max_retention_days(cx.env), (cx.now_ms)())?;
    if let Some(warning) = &expiry.warning {
        cx.lines.emit(warning);
    }
    let concurrency = upload_connections(&cx.var("ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY"), cores());
    let connections = concurrency.as_ref().map_or(1, |read| read.0);
    let block_size = cx.tuning.block_size;
    let last = Arc::new(Mutex::new(Instant::now()));
    let (lines, progressed) = (Arc::clone(&cx.lines), Arc::clone(&last));
    let options = UploadOptions {
        block_size,
        connections,
        store: cx.env.var("FAST_ARTIFACT_STORE").filter(|store| !store.is_empty()),
        content_type: content_type.to_owned(),
        retry: cx.tuning.storage,
        silence: cx.tuning.silence,
        user_agent: cx.user_agent(),
        progress: Some(Progress(Arc::new(move |sent| {
            lines.info(format!("Uploaded bytes {sent}"));
            *progressed.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
        }))),
        ..UploadOptions::default()
    };
    let mut upload = BlockUpload::unopened(options)?;
    let control = upload.control();
    let begin = |url: &str| {
        if inputs.archive {
            cx.lines.debug(format!("Creating Artifact archive with compressionLevel: {zlib_level}"));
        } else {
            cx.lines.debug(format!("Creating raw file upload stream for: {}", found.files_to_upload[0]));
        }
        if typed {
            cx.lines.info(format!("Uploading artifact: {file_name}"));
        }
        if let Some(why) = concurrency?.1 {
            cx.lines.info(why);
        }
        cx.lines.debug(if typed {
            format!(
                "Uploading artifact to blob storage with maxConcurrency: {connections}, bufferSize: {block_size}, contentType: {content_type}"
            )
        } else {
            format!("Uploading artifact zip to blob storage with maxConcurrency: {connections}, bufferSize: {block_size}")
        });
        cx.lines.info("Beginning upload of artifact content to blob storage");
        let timeout_ms = stall::upload_timeout_ms(&cx.var("ACTIONS_ARTIFACT_UPLOAD_TIMEOUT_MS"))?;
        *last.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
        control.open(url);
        Watchdog::start(timeout_ms, Arc::clone(&last), control.clone())
    };
    // The bytes are made while GitHub creates the artifact, and sent once it has said where to.
    let (begun, made) = thread::scope(|scope| {
        let making = scope.spawn(|| {
            if inputs.archive {
                send_zip(&entries, libdeflate_level(zlib_level), &mut upload)?;
            } else {
                send_file(&found.files_to_upload[0], &mut upload)?;
            }
            upload.end();
            Ok(())
        });
        let url = service.create(&name, typed.then_some(mime_type), expiry.at.map(context::system_time));
        let begun = url.map_err(Error::from).and_then(|url| begin(&url));
        if begun.is_err() {
            control.stop(ghartifact::Error::Thread("stopped"));
        }
        (begun, making.join().unwrap_or(Err(Error::Panicked)))
    });
    let watchdog = begun?;
    if let Err(error) = made {
        cx.lines.all(&unmade(&error));
        return Err(upload.abort().map_or(error, Error::Service));
    }
    let uploaded = upload.finish();
    let stalled = watchdog.fired();
    drop(watchdog);
    if stalled {
        return Err(Error::Service(ghartifact::Error::Stalled));
    }
    let uploaded = uploaded?;
    if uploaded.raced > 0 {
        cx.lines.info(format!("{} block request(s) ran long and were sent again on a new connection", uploaded.raced));
    }
    finalize(cx, &service, (&name, uploaded))
}

/// The lines after the bytes of artifact `name` are sent, and `FinalizeArtifact`.
fn finalize(cx: &Context, service: &Service, (name, uploaded): (&str, ghartifact::Uploaded)) -> Result<Done, Error> {
    let typed = cx.behaviour.typed_upload();
    let sha256_hex = uploaded.sha256_hex();
    cx.lines.info("Finished uploading artifact content to blob storage!");
    let what = if typed { "artifact" } else { "artifact zip" };
    cx.lines.info(format!("SHA256 digest of uploaded {what} is {sha256_hex}"));
    if uploaded.size == 0 {
        cx.lines.warning("No data was uploaded to blob storage. Reported upload byte count is 0.");
    }
    cx.lines.info("Finalizing artifact upload");
    let id = service.finalize(name, uploaded.size, &sha256_hex)?;
    let finalized = if typed { name.to_owned() } else { format!("{name}.zip") };
    cx.lines.info(format!("Artifact {finalized} successfully finalized. Artifact ID {id}"));
    Ok(Done { size: uploaded.size, sha256_hex, id })
}

/// The zip's entries in the stock order, each file with its mode, time and size now.
pub fn pack_entries(found: &SearchResult) -> Result<Vec<pack::Entry>, Error> {
    let listed = inputs::zip_entries(found)?;
    if listed.is_empty() {
        return Err(Error::Stock("No files were found to upload".to_owned()));
    }
    listed
        .into_iter()
        .map(|entry| {
            // The search never lists a directory; one handed in goes in as a directory entry.
            let Some(source) = entry.source else {
                let meta = zipfmt::Meta { name: format!("{}/", entry.zip_name), mode: 0o40755, mtime: 0 };
                return Ok(pack::Entry { meta, source: None, size: 0 });
            };
            let meta = fs::metadata(&source).map_err(|error| inputs::Error::Fs {
                op: "stat",
                path: source.to_string_lossy().into_owned(),
                source: error,
            })?;
            let zip_meta = zipfmt::Meta { name: entry.zip_name, mode: meta.mode(), mtime: meta.mtime() };
            Ok(pack::Entry { meta: zip_meta, source: Some(source), size: meta.len() })
        })
        .collect()
}

/// The stock action's lines for the bytes that could not be made because of `error`; none when it
/// is the upload that failed.
fn unmade(error: &Error) -> Vec<Log> {
    match error {
        Error::Zip(cause) => {
            vec![Log::Error("An error has occurred while creating the zip file for upload".to_owned()), Log::Info(crate::chain(cause))]
        }
        Error::FileRead(cause) => {
            vec![Log::Error("An error has occurred while reading the file for upload".to_owned()), Log::Error(cause.to_string())]
        }
        _ => Vec::new(),
    }
}

/// Packs `entries` into `upload`. A sink that fails is the upload's failure, which the caller
/// takes from the upload.
fn send_zip(entries: &[pack::Entry], level: u8, upload: &mut BlockUpload) -> Result<(), Error> {
    let options = pack::Options { level, threads: cores(), chunk: CHUNK };
    match pack::pack(entries, options, upload) {
        Ok(_) => Ok(()),
        Err(pack::Error::Zip(zipfmt::Error::Io(error))) => Err(Error::Send(error)),
        Err(error) => Err(Error::Zip(error)),
    }
}

/// Streams the file at `path` into `upload` as it is.
fn send_file(path: &str, upload: &mut BlockUpload) -> Result<(), Error> {
    let read_failed = |op: &str, error: io::Error| Error::FileRead(io::Error::other(format!("{error}, {op} '{path}'")));
    let mut file = File::open(path).map_err(|error| read_failed("open", error))?;
    let mut buffer = vec![0; CHUNK];
    loop {
        let read = match file.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(read_failed("read", error)),
        };
        upload.write_all(&buffer[..read]).map_err(Error::Send)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zlib_levels_run_one_level_higher_in_libdeflate_but_0_stays_stored() {
        let mapped: Vec<u8> = (0..=9).map(libdeflate_level).collect();
        assert_eq!(mapped, [0, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    }

    #[test]
    fn upload_connections_follow_the_stock_caps() {
        assert_eq!(upload_connections("", 4).unwrap(), (ghartifact::CONNECTIONS, None));
        let (asked, why) = upload_connections("12", 4).unwrap();
        assert_eq!((asked, why.as_deref()), (12, Some("Set concurrency based on the value set in ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY.")));
        let (capped, why) = upload_connections("100", 4).unwrap();
        assert_eq!(capped, 32);
        assert_eq!(
            why.as_deref(),
            Some(
                "ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY is higher than the cap of 32 based on the number of cpus. Set it to the maximum value allowed."
            )
        );
        assert_eq!(upload_connections("1000", 8).unwrap().0, 128);
        assert_eq!(upload_connections("1000", 64).unwrap().0, 300);
        assert_eq!(upload_connections("7 please", 4).unwrap().0, 7);
        for bad in ["0", "many", "-3"] {
            assert_eq!(
                upload_connections(bad, 4).unwrap_err().text(),
                "Invalid value set for ACTIONS_ARTIFACT_UPLOAD_CONCURRENCY env variable"
            );
        }
    }
}
