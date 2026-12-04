#!/usr/bin/env bash
: <<'ABOUT'
Nightly checks, called from .github/workflows/nightly.yml (and runnable by hand).

  scripts/nightly.sh sweep START COUNT   sweep seeds START..START+COUNT
  scripts/nightly.sh explore             exhaustive explorer at its default bound
  scripts/nightly.sh issue DIR           open or comment on the tracking issue

sweep and explore write into $OUT (default nightly-out/): the full log and, when
something fails, a report.md fragment plus a trace. issue collects every
report.md under DIR into one issue body and posts it with gh; DRY_RUN=1 prints
the body instead.

Environment: MUSYAWARAH (path to the CLI), BUG (default none), NODES (cluster
size, default 5), JOBS (default: all cores), OUT, SHRINK_TIMEOUT (seconds,
default 900).
ABOUT
set -euo pipefail

MUSYAWARAH=${MUSYAWARAH:-target/release/musyawarah}
BUG=${BUG:-none}
NODES=${NODES:-5}
OUT=${OUT:-nightly-out}
PAGE=https://kocwng.github.io/musyawarah/
TITLE="Nightly sweep found a violation"
PAGE_MAX_SEED=9007199254740991  # 2^53 - 1, the largest seed the page accepts

summary() { if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then cat >>"$GITHUB_STEP_SUMMARY"; else cat >/dev/null; fi; }

sweep() {
    local start=$1 count=$2 status=0
    local end=$((start + count))
    # the default shape needs no flag, and only it replays on the page
    local shape=""
    [ "$NODES" -eq 5 ] || shape="--nodes $NODES"
    mkdir -p "$OUT"
    echo "nightly sweep: seeds $start..$end, $NODES nodes, bug=$BUG"
    echo "sweep seeds \`$start..$end\`, $NODES nodes, bug=$BUG" | summary

    # shellcheck disable=SC2086 # $shape is empty or two words, unquoted on purpose
    "$MUSYAWARAH" sweep --start "$start" --seeds "$count" --bug "$BUG" $shape ${JOBS:+--jobs "$JOBS"} 2>&1 \
        | tee "$OUT/sweep.log" || status=$?
    [ "$status" -eq 0 ] && return 0

    local first seed what failing
    first=$(grep -m1 '^first: seed ' "$OUT/sweep.log") || {
        echo "sweep exited $status without naming a failing seed" | tee "$OUT/report.md"
        return "$status"
    }
    seed=$(sed -E 's/^first: seed ([0-9]+): .*/\1/' <<<"$first")
    what=$(sed -E 's/^first: seed [0-9]+: //' <<<"$first")
    failing=$(grep -m1 ' failing seeds$' "$OUT/sweep.log" | awk '{print $1}')

    : <<'NOTE'
    A 5-node sweep runs the default shape, so the failing seed itself replays
    on the page (up to seed 2^53 - 1). Other sizes, and whatever shape shrink
    lands on, the page cannot load; those only go out as trace files.
NOTE
    local shrunk
    echo "shrinking seed $seed"
    # shellcheck disable=SC2086
    if timeout "${SHRINK_TIMEOUT:-900}" "$MUSYAWARAH" shrink --bug "$BUG" --seed "$seed" $shape \
        --trace "$OUT/shrunk-trace.json" ${JOBS:+--jobs "$JOBS"} >"$OUT/shrink.log" 2>&1; then
        shrunk="\`musyawarah $(grep -m1 '^replay: musyawarah ' "$OUT/shrink.log" | sed 's/^replay: musyawarah //')\`, trace in \`shrunk-trace.json\`"
    else
        shrunk="shrink gave no result for bug=$BUG (see \`shrink.log\`); the full trace is in \`trace.json\`"
        # shellcheck disable=SC2086
        "$MUSYAWARAH" replay --seed "$seed" --bug "$BUG" $shape --trace "$OUT/trace.json" >"$OUT/replay.log" 2>&1 || true
    fi
    tail -n 20 "$OUT/shrink.log"

    local page="seed is past 2^53 - 1, the page cannot load it"
    [ "$seed" -le "$PAGE_MAX_SEED" ] && page="[open seed $seed on the replay page](${PAGE}#seed=$seed&bug=$BUG)"
    [ -z "$shape" ] || page="the page only loads 5-node runs; the trace is attached"

    cat >"$OUT/report.md" <<EOF
### sweep $start..$end, $NODES nodes

- first failing seed: **$seed** (${failing:-?} failing seeds in this range)
- violation: $what
- replay: \`musyawarah replay --seed $seed --bug $BUG${shape:+ $shape}\`
- page: $page
- shrunk: $shrunk
EOF
    summary <"$OUT/report.md"
    return 1
}

explore() {
    local status=0
    mkdir -p "$OUT"
    "$MUSYAWARAH" explore --bug "$BUG" 2>&1 | tee "$OUT/explore.log" || status=$?
    [ "$status" -eq 0 ] && return 0
    {
        echo "### explore (default bound)"
        echo
        echo '```'
        head -n 60 "$OUT/explore.log"
        echo '```'
    } >"$OUT/report.md"
    summary <"$OUT/report.md"
    return "$status"
}

issue() {
    local dir=$1 body run reports sha=${GITHUB_SHA:-unknown}
    run="${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-kocwng/musyawarah}/actions/runs/${GITHUB_RUN_ID:-0}"
    body=$(mktemp)
    reports=$(find "$dir" -name report.md 2>/dev/null | sort) || true
    {
        echo "Nightly run [#${GITHUB_RUN_NUMBER:-?}]($run) failed on \`${sha:0:7}\`."
        echo
        if [ -n "$reports" ]; then
            for r in $reports; do cat "$r"; echo; done
        else
            echo "No job left a report (it probably failed before testing, e.g. the build); see the run log."
        fi
        echo "Logs and traces: [run artifacts]($run#artifacts)."
    } >"$body"

    if [ -n "${DRY_RUN:-}" ]; then
        echo "--- $TITLE ---"
        cat "$body"
        return 0
    fi
    local open
    open=$(gh issue list --state open --search "in:title \"$TITLE\"" --json number,title \
        --jq ".[] | select(.title == \"$TITLE\") | .number" | head -n 1)
    if [ -n "$open" ]; then
        gh issue comment "$open" --body-file "$body"
    else
        gh issue create --title "$TITLE" --body-file "$body"
    fi
}

case "${1:-}" in
    sweep) [ $# -eq 3 ] || { echo "usage: $0 sweep START COUNT" >&2; exit 2; }; sweep "$2" "$3" ;;
    explore) explore ;;
    issue) [ $# -eq 2 ] || { echo "usage: $0 issue DIR" >&2; exit 2; }; issue "$2" ;;
    *) sed -n '5,7p' "$0" >&2; exit 2 ;;
esac
