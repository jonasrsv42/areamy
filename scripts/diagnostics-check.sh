#!/usr/bin/env bash
# Check how many errors the compiler prints for each wrong graph.
#
# The `compile_fail` doctests in src/graph/misuse.rs pin which error a wrong graph gives, not
# how many. This builds the library, compiles every tests/diagnostics/cases/*.rs against it
# (one wrong graph each), and compares the error count and the sorted error codes of each
# with tests/diagnostics/expected.txt. Any difference fails.
#
# Counts and codes are compared. Of the wording, only what a case asks for: a line
# `// hint: words` in a case means its first error must contain those words. Pin the crate's
# own words there, such as a note's `at(Multiplicity)`, not rustc's, which change between versions.
#
# The counts belong to the compiler as much as to the crate, and a new rustc can change them.
# A failure after a toolchain change means: read the full output this leaves under
# target/diagnostics/output/, and re-bless if it still reads well. expected.txt records the
# rustc it was written with.
#
# Usage, from any directory:
#   scripts/diagnostics-check.sh            # check
#   scripts/diagnostics-check.sh --bless    # rewrite expected.txt (alias: --update)
#   cargo test -- --ignored diagnostics     # the same check as a test
#
# Builds into target/diagnostics (override: DIAGNOSTICS_TARGET_DIR), a target directory of
# its own, so it can run while another cargo holds the main one.
set -euo pipefail

bless=false
case "${1:-}" in
"") ;;
--bless | --update) bless=true ;;
*)
    echo "usage: $0 [--bless|--update]" >&2
    exit 2
    ;;
esac

unset CDPATH
root="$(cd "$(dirname "$0")/.." && pwd)"
cases="$root/tests/diagnostics/cases"
expected="$root/tests/diagnostics/expected.txt"
target="${DIAGNOSTICS_TARGET_DIR:-$root/target/diagnostics}"
output="$target/output"

# Inside the repo, so cargo and rustc resolve the same toolchain.
cd "$root"

version="$(rustc --version)"
echo "==> $version"

# The rlib's path comes from cargo's own report of what it built.
echo "==> building the library"
rlib="$(cargo build --lib --target-dir "$target" --message-format=json-render-diagnostics |
    grep -o '"[^"]*/libareamy[^"/]*\.rlib"' | tail -n 1 | sed 's/"//g')"
if [ ! -f "$rlib" ]; then
    echo "error: cargo did not report an areamy rlib" >&2
    exit 1
fi

rm -rf "$output"
mkdir -p "$output"

# One line per case: name, error count, sorted error codes (one per error).
actual="$output/actual.txt"
for case in "$cases"/*.rs; do
    if [ ! -f "$case" ]; then
        echo "error: no cases in $cases" >&2
        exit 1
    fi
    name="$(basename "$case" .rs)"
    rustc --edition 2024 --emit=metadata --crate-name "$name" --out-dir "$output" \
        --extern areamy="$rlib" -L dependency="$(dirname "$rlib")/deps" \
        "$case" 2>"$output/$name.stderr" || true
    errors="$(grep -E '^error(\[E[0-9]+\])?: ' "$output/$name.stderr" |
        grep -v '^error: aborting due to' || true)"
    count="$(printf '%s' "$errors" | grep -c '' || true)"
    codes="$(printf '%s\n' "$errors" | sed -n -e 's/^error\[\(E[0-9]*\)\]: .*/\1/p' \
        -e 's/^error: .*/uncoded/p' | sort | tr '\n' ' ' | sed 's/ $//')"
    # Every case is a wrong graph: one that prints no error is a broken case or a broken run.
    if [ "$count" -eq 0 ]; then
        echo "error: $name printed no error: see $output/$name.stderr" >&2
        exit 1
    fi
    # `// hint: words` in a case: its first error must contain them.
    while read -r hint; do
        if ! sed -n '/^error/,/^$/p;/^$/q' "$output/$name.stderr" | grep -qF -- "$hint"; then
            codes="$codes, first error lacks: $hint"
        fi
    done < <(sed -n 's|^// hint: ||p' "$case")
    printf '%-48s %s %s\n' "$name" "$count" "${codes:--}"
done >"$actual"

if $bless; then
    {
        echo "# Errors the compiler prints for each wrong graph in cases/: the count, then the sorted"
        echo "# error codes, one per error. Checked by scripts/diagnostics-check.sh, rewritten by its"
        echo "# --bless. Written with:"
        echo "# $version"
        cat "$actual"
    } >"$expected"
    echo "==> blessed $(grep -c '' "$actual") cases into ${expected#"$root"/}"
    exit 0
fi

failed=0
while read -r name got; do
    want="$(sed -n "s/^$name  *//p" "$expected")"
    if [ "$got" = "$want" ]; then
        printf 'ok    %-48s %s\n' "$name" "$got"
    else
        printf 'FAIL  %-48s %s (expected: %s)\n' "$name" "$got" "${want:-no entry}"
        failed=$((failed + 1))
    fi
done <"$actual"

# Entries whose case is gone.
while read -r name want; do
    if [ ! -f "$cases/$name.rs" ]; then
        printf 'FAIL  %-48s no such case (expected: %s)\n' "$name" "$want"
        failed=$((failed + 1))
    fi
done < <(grep -v '^#' "$expected")

if [ "$failed" -ne 0 ]; then
    echo "==> $failed differ from ${expected#"$root"/}"
    echo "    full compiler output: ${output#"$root"/}/<case>.stderr"
    blessed="$(sed -n 's/^# \(rustc .*\)/\1/p' "$expected")"
    if [ "$blessed" != "$version" ]; then
        echo "    expected.txt was written with $blessed: counts can change with the compiler"
    fi
    echo "    if the new output is right: $0 --bless"
    exit 1
fi
echo "==> all $(grep -c '' "$actual") cases ok"
