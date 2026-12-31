#!/bin/bash
# Adds lines to the blob reader that tell when each request began and ended and which were refused: for the trial only.
set -euo pipefail
f=$1/crates/ghartifact/src/blob.rs
perl -0pi -e '
  s/(fn refusal\(.*?let status = response\.status\(\)\.as_u16\(\);\n)/$1    eprintln!("trace {} HTTP {status} {action}", at());\n/s or die "refusal";
  s/(fn fetch\(race: &Race\) -> Result<Vec<u8>, Miss> \{\n)/$1    eprintln!("trace {} start {} {}", at(), race.range.offset, race.range.len);\n/ or die "fetch";
  s/(        Ok\(0\) => )Ok\(bytes\),/$1\{\n            eprintln!("trace {} end {} {}", at(), range.offset, range.len);\n            Ok(bytes)\n        }/ or die "end";
  s/(    pub fn new\(url: String, resign: Resign, options: &BlobOptions\) -> Self \{\n)/$1        eprintln!("trace {} blob", at());\n/ or die "new";
  $_ .= "\nfn at() -> u128 {\n    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()\n}\n";
' "$f"
# What the trial varies, in the program that has it.
f=$1/crates/cli/src/download.rs
! grep -q 'fn reading(' "$f" || perl -0pi -e '
  s/fn reading\(/fn ruled(/;
  $_ .= "\nfn reading(size: u64, round_trip: Duration, share: u64) -> unpack::Options {\n    let mut options = ruled(size, round_trip, share);\n    let set = |name: &str| std::env::var(name).ok().and_then(|value| value.parse::<usize>().ok());\n    options.connections = set(\"FA_CONNECTIONS\").unwrap_or(options.connections);\n    options.span_bytes = set(\"FA_SPAN_KIB\").map_or(options.span_bytes, |kib| kib << 10);\n    eprintln!(\"trace 0 reading {} ms {} {}\", round_trip.as_millis(), options.connections, options.span_bytes);\n    options\n}\n";
' "$f"
