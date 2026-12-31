#!/bin/bash
# phases.sh <label>: mean times of a download's parts, from the traces.
set -euo pipefail
for side in $(ls "$RUNNER_TEMP/measured/$1"-*.trace | sed "s|.*-||; s|\.trace||" | sort -u); do
  for t in "$RUNNER_TEMP/measured/$1"-*-$side.trace; do
    awk -v begin="$(cat "${t%.trace}.begin")" -v done="$(cat "${t%.trace}.end")" '
      $3 == "blob" { blob = $2 } $3 == "start" { n++; if (!first) first = $2; else if (!second) second = $2 }
      $3 == "end" { ends++; if (ends == 1) tail = $2; last = $2; took += 0 } $3 == "HTTP" { refused++ }
      END { if (!first) first = tail = second = last = done; if (!second) second = tail;
        print blob - begin, first - blob, tail - first, last - second, done - last, n, refused + 0 }' "$t"
  done | awk -v k="$1 $side" '{ for (i = 1; i <= 7; i++) s[i] += $i } END { printf "%s: signed after %.0f, asked for size %.0f, tail %.0f, the rest %.0f, end %.0f ms; %.1f ranges, %d refused in all\n", k, s[1]/NR, s[2]/NR, s[3]/NR, s[4]/NR, s[5]/NR, s[6]/NR, s[7] }'
done
