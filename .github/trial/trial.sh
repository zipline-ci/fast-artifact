#!/bin/bash
# Uploads artifacts of the sizes that matter, then downloads each by turns with both programs.
set -euo pipefail
bin=$RUNNER_TEMP/bin; in=$RUNNER_TEMP/in; out=$RUNNER_TEMP/out; log=$RUNNER_TEMP/measured
mkdir -p "$in" "$log"
rounds=${ROUNDS:-10}
up() { # name path
  env "INPUT_NAME=$1" "INPUT_PATH=$2" INPUT_IF-NO-FILES-FOUND=error INPUT_COMPRESSION-LEVEL=6 INPUT_OVERWRITE=false \
    INPUT_INCLUDE-HIDDEN-FILES=false INPUT_ARCHIVE=true INPUT_RETENTION-DAYS=1 "$bin/old" upload > "$log/up-$1.txt" 2>&1 ||
    { tail -5 "$log/up-$1.txt"; exit 1; }
}
declare -A arm=([old]="" [new]="")
down() { # side output-name input...
  local side=$1 to=$2; shift 2
  local program=vary; [ $side != old ] && [ $side != new ] || program=$side
  env ${arm[$side]} INPUT_MERGE-MULTIPLE=false INPUT_SKIP-DECOMPRESS=false INPUT_DIGEST-MISMATCH=error "INPUT_PATH=$out" "$@" \
    "$bin/$program" download > "$log/$to.txt" 2> "$log/$to.trace"
}
# files <dir> <count> <bytes each>: files that do not compress
files() { mkdir -p "$1"; for ((i = 0; i < $2; i++)); do head -c "$3" /dev/urandom > "$1/$i.bin"; done; }
files "$in/mb44" 1100 40000
files "$in/mb157" 157 1000000
files "$in/mb2" 35 50000
files "$in/mb20" 500 40000
files "$in/kb10" 1 10000
for n in 1 2 3 4 5; do files "$in/many90-$n" 9 10000000; done
for ((n = 0; n < 45; n++)); do files "$in/tiny-$n" 1 400; done
t=$(date +%s.%N)
for name in mb44 mb20 mb157 mb2 kb10 many90-1 many90-2 many90-3 many90-4 many90-5; do up $name "$in/$name"; done
export -f up; export bin log
seq 0 44 | xargs -P 6 -I{} bash -c 'up tiny-{} "'"$in"'/tiny-{}"'
echo "uploads $(echo "$(date +%s.%N) - $t" | bc) s"
sides=(old new)
# measure <label> <source dir or empty> <input...>
measure() {
  local label=$1 count=$2; shift 2
  for ((r = 1; r <= count; r++)); do
    for ((k = 0; k < ${#sides[@]}; k++)); do
      local side=${sides[(k + r) % ${#sides[@]}]}
      rm -rf "$out"
      local a b; a=$(date +%s%N); echo $((a / 1000000)) > "$log/$label-$r-$side.begin"
      if ! down $side "$label-$r-$side" "$@"; then echo "$label $side FAILED"; tail -3 "$log/$label-$r-$side.txt"; exit 1; fi
      b=$(date +%s%N); echo $((b / 1000000)) > "$log/$label-$r-$side.end"
      case $label in
        many90 | tiny) for d in "$out"/*/; do cmp -s <(cd "$d" && cat *) <(cd "$in/$(basename "$d")" && cat *) || { echo "$label differs"; exit 1; }; done ;;
        *) diff -rq "$in/$label" "$out" ;;
      esac
      echo "$label $side $r $(((b - a) / 1000000))" | tee -a "$log/times.txt"
    done
  done
}
measure mb44 "$rounds" INPUT_NAME=mb44
host=$(sed -n 's|.*blob download url: https://\([^/]*\)/.*|\1|p' "$log/mb44-1-old.txt" | head -1)
echo "store $host"
for i in 1 2 3; do
  curl -s -o /dev/null -w 'dns %{time_namelookup} connect %{time_connect} tls %{time_appconnect} first byte %{time_starttransfer} from %{remote_ip}\n' "https://$host/"
done
curl -sv -o /dev/null "https://$host/" 2>&1 | grep -E 'SSL connection|TLSv1\.[23] \(OUT\), TLS h' | head -3 || true
measure kb10 "$rounds" INPUT_NAME=kb10
measure mb2 "$rounds" INPUT_NAME=mb2
measure mb20 "$rounds" INPUT_NAME=mb20
measure mb157 "$rounds" INPUT_NAME=mb157
measure tiny 5 'INPUT_PATTERN=tiny-*'
# strict: never more than 32 connections for all five together
arm[strict]="FA_CONNECTIONS=6"
sides=(old new strict)
measure many90 "$rounds" 'INPUT_PATTERN=many90-*'
arm[vary]=""
sides=(vary)
for label in mb44 mb157; do measure $label 3 INPUT_NAME=$label; done
sides=(old new)
# the most connections to the store at once, sampled outside the timed rounds
for label in mb44 mb157 tiny many90; do
  for side in old new; do
    case $label in mb44 | mb157) want=INPUT_NAME=$label ;; *) want="INPUT_PATTERN=$label-*" ;; esac
    rm -rf "$out"
    down $side "count-$label-$side" "$want" & pid=$!
    most=0
    while kill -0 $pid 2> /dev/null; do
      now=$(ss -tnpH state established dport = :443 2> /dev/null | awk -v p="\"$side\"" 'index($0, p) { n++ } END { print n + 0 }')
      ((now <= most)) || most=$now
    done
    wait $pid
    echo "connections $label $side $most" | tee -a "$log/times.txt"
  done
done
echo "--- mean, min, max (ms)"
awk '$1 != "connections" { k = $1 " " $2; s[k] += $4; n[k]++; if (!(k in lo) || $4 < lo[k]) lo[k] = $4; if ($4 > hi[k]) hi[k] = $4 }
  END { for (k in s) printf "%s n=%d mean=%.0f min=%d max=%d\n", k, n[k], s[k] / n[k], lo[k], hi[k] }' "$log/times.txt" | sort
echo "refused answers in the traced downloads: $(cat "$log"/*.trace | grep -cE 'trace [0-9]+ HTTP' || true) of $(cat "$log"/*.trace | grep -c ' start ' || true) ranges"
