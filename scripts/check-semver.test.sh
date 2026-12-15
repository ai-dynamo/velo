#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# End-to-end test for scripts/check-semver.sh.
#
# check-semver.sh runs top-to-bottom (it is not sourceable), so this drives
# the real script against a throwaway git fixture repo rather than
# unit-testing its functions. It stubs `cargo` and `curl` on PATH: the cargo
# stub forces a "breaking change" and records its arguments, and the curl
# stub serves a fixture crates.io index from a directory. The test needs no
# network and no real cargo-semver-checks install.
#
# Usage: bash scripts/check-semver.test.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHECK_SEMVER="${CHECK_SEMVER:-${SCRIPT_DIR}/check-semver.sh}"

TMP_ROOT=$(mktemp -d)
trap 'rm -rf "$TMP_ROOT"' EXIT

pass_count=0
fail_count=0

# The case run_case ran last, so a failure can name the gate's exit code:
# "the output is right but the case failed" is otherwise a guess.
last_case=""

report() {
    local name="$1" ok="$2" detail="$3"
    if [[ "$ok" == "0" ]]; then
        echo "ok   - $name"
        pass_count=$((pass_count + 1))
    else
        echo "FAIL - $name"
        if [[ -n "$last_case" ]]; then
            echo "       exit code: $(cat "$TMP_ROOT/$last_case.exit" 2>/dev/null || echo missing)"
        fi
        sed 's/^/       /' <<<"$detail"
        fail_count=$((fail_count + 1))
    fi
    # One report per case: a later case that does not set it must not print
    # this case's exit code.
    last_case=""
}

# ── Stubs on PATH ──────────────────────────────────────────────────────────
# check-semver.sh calls the standalone `cargo-semver-checks` binary once (to
# check its installed version) and `cargo semver-checks check-release`
# separately. Stub both, so the test controls whether a "breaking change" is
# reported without one existing in the fixture crate's source.
# CARGO_SEMVER_EXIT=0 makes the stub report no breaking change, as the real
# tool does for a pre-1.0 change across a minor version in either direction.
STUB_BIN="$TMP_ROOT/bin"
mkdir -p "$STUB_BIN"

cat > "$STUB_BIN/cargo-semver-checks" <<'STUB'
#!/usr/bin/env bash
echo "cargo-semver-checks 0.47.0"
STUB
chmod +x "$STUB_BIN/cargo-semver-checks"

cat > "$STUB_BIN/cargo" <<'STUB'
#!/usr/bin/env bash
echo "$*" >> "$CARGO_ARGS_LOG"
if [[ "$1" == "semver-checks" ]]; then
    if [[ "${CARGO_SEMVER_EXIT:-1}" == "0" ]]; then
        echo "Summary no semver update required"
        exit 0
    fi
    echo "--- failure some_lint: fixture-forced breaking change ---"
    exit 1
fi
echo "unexpected cargo invocation: $*" >&2
exit 1
STUB
chmod +x "$STUB_BIN/cargo"

# The curl stub serves "$INDEX_DIR/<index path>" for any URL under
# $SEMVER_INDEX_URL, and answers 404 for a crate the fixture index lacks, as
# the sparse index does. INDEX_FAIL=1 makes it fail like an unreachable host,
# INDEX_STATUS answers that HTTP status, and INDEX_BODY answers 200 with that
# body for every crate.
cat > "$STUB_BIN/curl" <<'STUB'
#!/usr/bin/env bash
out="" url=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        -o) out="$2"; shift 2 ;;
        "${SEMVER_INDEX_URL}"/*) url="$1"; shift ;;
        *) shift ;;
    esac
done
if [[ "${INDEX_FAIL:-0}" == "1" ]]; then
    echo "curl: (6) Could not resolve host" >&2
    exit 6
fi
if [[ -n "${INDEX_STATUS:-}" ]]; then
    echo "error" > "$out"
    printf '%s' "$INDEX_STATUS"
    exit 0
fi
if [[ -n "${INDEX_BODY:-}" ]]; then
    printf '%s\n' "$INDEX_BODY" > "$out"
    printf 200
    exit 0
fi
path="${url#"${SEMVER_INDEX_URL}"/}"
if [[ -f "$INDEX_DIR/$path" ]]; then
    cp "$INDEX_DIR/$path" "$out"
    printf 200
else
    : > "$out"
    printf 404
fi
STUB
chmod +x "$STUB_BIN/curl"

export PATH="$STUB_BIN:$PATH"
export SEMVER_INDEX_URL="https://index.test"
export INDEX_DIR="$TMP_ROOT/index"
export CARGO_ARGS_LOG="$TMP_ROOT/cargo-args.log"

# Records versions of a crate in the fixture index, one sparse-index line
# each. A version with a trailing "!" is yanked.
publish() {
    local name="$1"; shift
    local path v yanked
    case ${#name} in
        1) path="1/${name}" ;;
        2) path="2/${name}" ;;
        3) path="3/${name:0:1}/${name}" ;;
        *) path="${name:0:2}/${name:2:2}/${name}" ;;
    esac
    mkdir -p "$INDEX_DIR/$(dirname "$path")"
    : > "$INDEX_DIR/$path"
    for v in "$@"; do
        yanked=false
        if [[ "$v" == *! ]]; then
            yanked=true
            v="${v%!}"
        fi
        printf '{"name":"%s","vers":"%s","deps":[],"cksum":"0","features":{},"yanked":%s}\n' \
            "$name" "$v" "$yanked" >> "$INDEX_DIR/$path"
    done
}

reset_index() {
    rm -rf "$INDEX_DIR" "$CARGO_ARGS_LOG"
    mkdir -p "$INDEX_DIR"
}

GIT="git -c user.email=test@example.com -c user.name=test -c commit.gpgsign=false"

# ── Fixture repo builder ───────────────────────────────────────────────────
# Lays down a workspace shaped like velo's: a virtual root manifest with
# [workspace.package] version, one crate that inherits it
# (version.workspace = true, mirrors lib/velo), and one crate with a literal
# version (mirrors lib/velo-ext). $1: root version, $2: literal-crate
# version, $3: commit message, $4: a marker written into both crates' lib.rs
# so consecutive commits always produce a real diff there. That diff is what
# makes check-semver.sh select both crates as changed.
write_fixture_commit() {
    local root_version="$1" literal_version="$2" message="$3" marker="$4"

    cat > Cargo.toml <<EOF
[workspace]
members = ["lib/velo", "lib/velo-ext"]
resolver = "3"

[workspace.package]
version = "${root_version}"
edition = "2024"
EOF
    # VELO_DEP_BLOCK appends literal TOML (printf %b escapes), for other
    # spellings of the velo requirement. VELO_HUB=1 adds a crate that
    # inherits it, as lib/velo-hub does.
    if [[ -n "${VELO_DEP_BLOCK:-}" ]]; then
        printf '\n%b\n' "$VELO_DEP_BLOCK" >> Cargo.toml
    fi
    if [[ "${VELO_HUB:-0}" == "1" ]]; then
        mkdir -p lib/velo-hub/src
        if [[ "${VELO_HUB_DOTTED:-0}" == "1" ]]; then
            printf '[package]\nname = "velo-hub"\nversion.workspace = true\nedition.workspace = true\n\n[dependencies]\nvelo.workspace = true\n' > lib/velo-hub/Cargo.toml
        else
            printf '[package]\nname = "velo-hub"\nversion.workspace = true\nedition.workspace = true\n\n[dependencies]\nvelo = { workspace = true }\n' > lib/velo-hub/Cargo.toml
        fi
        echo "pub fn touch() {} // ${marker}" > lib/velo-hub/src/lib.rs
    fi
    # VELO_REQ adds the workspace velo requirement velo-hub inherits.
    if [[ -n "${VELO_REQ:-}" ]]; then
        printf '\n[workspace.dependencies]\nvelo-ext = { path = "lib/velo-ext", version = "=%s" }\nvelo = { path = "lib/velo", version = "%s", default-features = false }\n' \
            "$literal_version" "$VELO_REQ" >> Cargo.toml
    fi

    mkdir -p lib/velo/src lib/velo-ext/src
    if [[ "${INLINE_WS:-0}" == "1" ]]; then
        printf '[package]\nname = "velo"\nversion = { workspace = true }\nedition.workspace = true\n' > lib/velo/Cargo.toml
    else
        cat > lib/velo/Cargo.toml <<'EOF'
[package]
name = "velo"
version.workspace = true
edition.workspace = true
EOF
    fi
    echo "pub fn touch() {} // ${marker}" > lib/velo/src/lib.rs

    cat > lib/velo-ext/Cargo.toml <<EOF
[package]
name = "velo-ext"
version = "${literal_version}"
edition = "2024"
EOF
    echo "pub fn touch() {} // ${marker}" > lib/velo-ext/src/lib.rs

    git add -A
    $GIT commit -q -m "$message"
}

# Builds a fixture repo with a base commit and a change commit, and runs the
# gate on the change. $1: case name, $2/$3: base versions (root, literal),
# $4/$5: change versions, $6: optional source marker for the change commit.
# Leaves $TMP_ROOT/<case>.out and .exit.
run_case() {
    local name="$1" base_root="$2" base_lit="$3" pr_root="$4" pr_lit="$5"
    # A 6th argument keeps the crates' sources unchanged, so the change
    # touches only the manifests.
    local change_marker="${6:-change}"
    local repo="$TMP_ROOT/repo-$name"
    last_case="$name"
    mkdir -p "$repo"
    (
        cd "$repo"
        git init -q -b main
        write_fixture_commit "$base_root" "$base_lit" "base" "base"
        local base_sha
        base_sha=$(git rev-parse HEAD)
        write_fixture_commit "$pr_root" "$pr_lit" "change" "$change_marker"
        set +e
        BASE_REF="$base_sha" bash "$CHECK_SEMVER" > "$TMP_ROOT/$name.out" 2>&1
        echo $? > "$TMP_ROOT/$name.exit"
        set -e
    )
}

# ── (pipe) output checks read a here-string, not a pipe ─────────────────────
# Under pipefail, `echo "$out" | grep -q X` fails when grep finds X and exits
# before echo has written the rest: echo gets SIGPIPE. bash writes echo's
# output one line per write(), so this can happen at any size, and it did:
# a case failed with exit code 0 and the expected line in its output, about
# once in 100 runs of this script on two busy CPUs. Over the pipe buffer it
# fails nearly every time. Show both forms on output that size, then check
# that neither script uses the pipe form.
big="velo: breaking changes, but version bumped 0.10.0 -> 0.11.0"$'\n'
big+=$(printf 'padding line %06d\n' $(seq 1 20000))
piped_failures=0 herestring_failures=0
for _ in 1 2 3 4 5; do
    (echo "$big" | grep -qF 'version bumped 0.10.0') || piped_failures=$((piped_failures + 1))
    grep -qF 'version bumped 0.10.0' <<<"$big" || herestring_failures=$((herestring_failures + 1))
done
last_case=""
ok=1
if [[ "$piped_failures" -gt 0 && "$herestring_failures" -eq 0 ]]; then
    ok=0
fi
report "(pipe) a here-string check survives output a pipe check fails on" "$ok" \
    "pipe form failed $piped_failures of 5, here-string form failed $herestring_failures of 5"

pipe_sites=$(grep -nE '(echo|printf)[^|#]*\|[[:space:]]*grep([[:space:]]|$)' \
    "$CHECK_SEMVER" "${BASH_SOURCE[0]}" | grep -vE ':[[:space:]]*#' | grep -vF '(echo "$big" |' || true)
ok=1
if [[ -z "$pipe_sites" ]]; then
    ok=0
fi
report "(pipe) no script pipes echo or printf into grep" "$ok" "$pipe_sites"

# The lint must also catch other spellings: put the pipe form back into a copy
# of the gate with the options in another order, and run this script on it.
if [[ -z "${SEMVER_LINT_NESTED:-}" ]]; then
    gate_source=$(cat "$CHECK_SEMVER")
    here_string='grep -qE "^${crate_dir}/" <<<"$changed_files"'
    # Built from parts, so the lint does not flag this line.
    bar='|'
    piped='echo "$changed_files" '"$bar"' grep -Eq "^${crate_dir}/"'
    nested_exit=0
    if [[ "$gate_source" == *"$here_string"* ]]; then
        printf '%s\n' "${gate_source/"$here_string"/"$piped"}" > "$TMP_ROOT/piped-gate.sh"
        SEMVER_LINT_NESTED=1 CHECK_SEMVER="$TMP_ROOT/piped-gate.sh" \
            timeout 300 bash "${BASH_SOURCE[0]}" > "$TMP_ROOT/piped-gate.out" 2>&1 || nested_exit=$?
    fi
    ok=1
    if [[ "$nested_exit" != "0" ]] \
        && grep -qF 'FAIL - (pipe) no script pipes echo or printf into grep' "$TMP_ROOT/piped-gate.out"; then
        ok=0
    fi
    report "(pipe) the lint finds a pipe into grep -Eq" "$ok" \
        "nested exit $nested_exit; $(grep -F '(pipe) no script' "$TMP_ROOT/piped-gate.out" 2>/dev/null)"
fi

# ── (a) a breaking change at the published version fails ───────────────────
# velo inherits its version from [workspace.package] and velo-ext has a
# literal one, so this also proves both extractions work. The gate must
# compare against the published versions and pass them to
# cargo-semver-checks as the baseline.
reset_index
publish velo 0.9.0 0.10.0
publish velo-ext 0.5.0
run_case a 0.10.0 0.5.0 0.10.0 0.5.0
out=$(cat "$TMP_ROOT/a.out")
ok=1
if [[ "$(cat "$TMP_ROOT/a.exit")" == "1" ]] \
    && grep -qF 'latest published version: 0.10.0' <<<"$out" \
    && grep -qF 'latest published version: 0.5.0' <<<"$out" \
    && grep -qF -- '--package velo --baseline-version 0.10.0' "$CARGO_ARGS_LOG" \
    && grep -qF -- '--package velo-ext --baseline-version 0.5.0' "$CARGO_ARGS_LOG" \
    && ! grep -qi 'unbound variable' <<<"$out" \
    && ! grep -qi 'workspace = true' <<<"$out"; then
    ok=0
fi
report "(a) a breaking change at the published version fails, checked against the published baseline" "$ok" "$out"

# ── (b) a bump that main already carries covers a later breaking change ─────
# The rule this gate enforces: a version is bumped against the latest
# published version, for everything merged since that publish. Main went to
# 0.11.0 (and velo-ext to 0.6.0) in an earlier change; this change is also
# breaking and keeps those versions. It must pass. A gate that compares
# against the base branch instead sees 0.11.0 -> 0.11.0 and fails it.
reset_index
publish velo 0.9.0 0.10.0
publish velo-ext 0.5.0
run_case b 0.11.0 0.6.0 0.11.0 0.6.0
out=$(cat "$TMP_ROOT/b.out")
ok=1
if [[ "$(cat "$TMP_ROOT/b.exit")" == "0" ]] \
    && grep -qF 'version bumped 0.10.0 -> 0.11.0' <<<"$out" \
    && grep -qF 'version bumped 0.5.0 -> 0.6.0' <<<"$out"; then
    ok=0
fi
report "(b) a bump main already carries over the published version covers a later breaking change" "$ok" "$out"

# ── (c) yanked versions are not the baseline ───────────────────────────────
# 0.11.0 was published and yanked. The baseline is 0.10.0, so 0.11.0 on the
# change is a sufficient bump.
reset_index
publish velo 0.10.0 0.11.0!
publish velo-ext 0.5.0
run_case c 0.10.0 0.6.0 0.11.0 0.6.0
out=$(cat "$TMP_ROOT/c.out")
ok=1
if [[ "$(cat "$TMP_ROOT/c.exit")" == "0" ]] \
    && grep -qF 'version bumped 0.10.0 -> 0.11.0' <<<"$out"; then
    ok=0
fi
report "(c) a yanked version is not the baseline" "$ok" "$out"

# ── (d) an unparseable version fails loudly ─────────────────────────────────
# A version that check_bump_sufficient's `.`-split cannot compare must give a
# clear ::error:: and a clean exit 1: never an "unbound variable" or "invalid
# arithmetic operator" abort, and never a silent pass.
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
run_case d 0.10.0 0.5.0 0.10 0.5.0
out=$(cat "$TMP_ROOT/d.out")
ok=1
if [[ "$(cat "$TMP_ROOT/d.exit")" == "1" ]] \
    && grep -qi '::error::Could not parse version' <<<"$out" \
    && ! grep -qi 'unbound variable' <<<"$out" \
    && ! grep -qi 'invalid arithmetic operator' <<<"$out"; then
    ok=0
fi
report "(d) an unparseable version fails loudly with ::error:: and exit 1" "$ok" "$out"

# ── (e) `+build` metadata compares on the semver core ──────────────────────
# crates/ucx-rs pins `0.1.0+ucx.1.22.0`: the metadata records the vendored UCX
# release and, per semver 2.0 section 10, takes no part in precedence. A
# correctly bumped ucx-rs must pass. Rejecting the whole string as
# unparseable would make every future ucx-rs breaking change unsatisfiable.
reset_index
publish ucx-rs "0.1.0+ucx.1.22.0"
{
    repo="$TMP_ROOT/repo-e"
    mkdir -p "$repo"
    last_case=e
    (
        cd "$repo"
        git init -q -b main
        write_ucx_commit() {
            mkdir -p crates/ucx-rs/src
            printf '[workspace]\nmembers = ["crates/ucx-rs"]\nresolver = "3"\n\n[workspace.package]\nversion = "0.10.0"\nedition = "2024"\n' > Cargo.toml
            printf '[package]\nname = "ucx-rs"\nversion = "%s"\nedition = "2024"\n' "$1" > crates/ucx-rs/Cargo.toml
            echo "pub fn touch() {} // $2" > crates/ucx-rs/src/lib.rs
            git add -A
            $GIT commit -q -m "$2"
        }
        write_ucx_commit "0.1.0+ucx.1.22.0" base
        base_sha=$(git rev-parse HEAD)
        write_ucx_commit "0.2.0+ucx.1.22.0" change
        set +e
        BASE_REF="$base_sha" bash "$CHECK_SEMVER" > "$TMP_ROOT/e.out" 2>&1
        echo $? > "$TMP_ROOT/e.exit"
        set -e
    )
}
out=$(cat "$TMP_ROOT/e.out")
ok=1
if [[ "$(cat "$TMP_ROOT/e.exit")" == "0" ]] \
    && grep -qF 'breaking changes, but version bumped' <<<"$out" \
    && grep -qF -- '--package ucx-rs --baseline-version 0.1.0+ucx.1.22.0' "$CARGO_ARGS_LOG" \
    && ! grep -qi 'Could not parse version' <<<"$out" \
    && ! grep -qi 'invalid arithmetic operator' <<<"$out"; then
    ok=0
fi
# What a failure of (e) would print, read in a subshell so (e) still reports.
e_failure=$(report "(e)" 1 "")
report "(e) ucx-rs's +build metadata compares on the semver core, and the baseline keeps it; a correct bump passes" "$ok" "$out"
ok=1
if grep -qFx "       exit code: $(cat "$TMP_ROOT/e.exit")" <<<"$e_failure"; then
    ok=0
fi
report "(report) a case run outside run_case prints its own exit code" "$ok" "$e_failure"

# ── (f) a crate that was never published is skipped ─────────────────────────
# The index answers 404 for it, so there is no baseline to break.
reset_index
publish velo-ext 0.5.0
run_case f 0.10.0 0.6.0 0.10.0 0.6.0
out=$(cat "$TMP_ROOT/f.out")
ok=1
if [[ "$(cat "$TMP_ROOT/f.exit")" == "0" ]] \
    && grep -qF 'velo: never published, skipping semver check' <<<"$out" \
    && ! grep -qF -- '--package velo ' "$CARGO_ARGS_LOG"; then
    ok=0
fi
report "(f) a crate the registry has never seen is skipped" "$ok" "$out"

# ── (g) an unreachable index fails, and is not read as "unpublished" ────────
# Reading a network error as a 404 would skip every check and pass.
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
INDEX_FAIL=1 run_case g 0.10.0 0.5.0 0.10.0 0.5.0
out=$(cat "$TMP_ROOT/g.out")
ok=1
if [[ "$(cat "$TMP_ROOT/g.exit")" == "1" ]] \
    && grep -qF '::error::Could not reach' <<<"$out" \
    && ! grep -qF 'never published' <<<"$out"; then
    ok=0
fi
report "(g) an unreachable index fails the gate instead of skipping the check" "$ok" "$out"


# ── (h) an HTTP 200 that is not an index fails ───────────────────────────────
# A proxy or a captive portal can answer 200 with a page. Reading that as
# "never published" would skip every check and pass.
reset_index
INDEX_BODY='<html>sign in</html>' run_case h 0.10.0 0.5.0 0.10.0 0.5.0
out=$(cat "$TMP_ROOT/h.out")
ok=1
if [[ "$(cat "$TMP_ROOT/h.exit")" == "1" ]] \
    && grep -qF 'with a body that is not an index entry' <<<"$out" \
    && ! grep -qF 'never published' <<<"$out"; then
    ok=0
fi
report "(h) an HTTP 200 whose body is not an index fails the gate" "$ok" "$out"

# ── (i) a crate whose every version is yanked fails ──────────────────────────
# There is no baseline to check against, and that needs a person's decision.
reset_index
publish velo 0.10.0! 0.11.0!
publish velo-ext 0.5.0
run_case i 0.11.0 0.5.0 0.11.0 0.5.0
out=$(cat "$TMP_ROOT/i.out")
ok=1
if [[ "$(cat "$TMP_ROOT/i.exit")" == "1" ]] \
    && grep -qF 'every published version' <<<"$out" \
    && ! grep -qF 'never published' <<<"$out"; then
    ok=0
fi
report "(i) a crate with every version yanked fails the gate" "$ok" "$out"

# ── (j) an index error status fails ──────────────────────────────────────────
reset_index
INDEX_STATUS=500 run_case j 0.10.0 0.5.0 0.10.0 0.5.0
out=$(cat "$TMP_ROOT/j.out")
ok=1
if [[ "$(cat "$TMP_ROOT/j.exit")" == "1" ]] \
    && grep -qF 'answered HTTP 500' <<<"$out" \
    && ! grep -qF 'never published' <<<"$out"; then
    ok=0
fi
report "(j) an index error status other than 404 fails the gate" "$ok" "$out"

# ── (k) a version below the published one fails ─────────────────────────────
# cargo-semver-checks treats any minor change before 1.0 as allowed to break,
# in either direction, so it passes 0.9.0 against a published 0.10.0. The
# stub reports no breaking change here, as the real tool would. A bad merge
# that lowers the version must still fail.
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
CARGO_SEMVER_EXIT=0 run_case k 0.10.0 0.5.0 0.9.0 0.5.0
out=$(cat "$TMP_ROOT/k.out")
ok=1
if [[ "$(cat "$TMP_ROOT/k.exit")" == "1" ]] \
    && grep -qF 'is below its latest published version 0.10.0' <<<"$out"; then
    ok=0
fi
report "(k) a version below the latest published version fails the gate" "$ok" "$out"

# ── (l) a change to the root manifest selects the crates that inherit it ─────
# velo takes its version from [workspace.package] in the root Cargo.toml. A
# change that touches only that file can change velo's version, so velo must
# be checked.
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
run_case l 0.11.0 0.5.0 0.10.0 0.5.0 base
out=$(cat "$TMP_ROOT/l.out")
ok=1
if [[ "$(cat "$TMP_ROOT/l.exit")" == "1" ]] \
    && grep -qF 'Checking velo against 0.10.0' <<<"$out" \
    && grep -qF 'version on this change:   0.10.0' <<<"$out" \
    && ! grep -qF 'Checking velo-ext' <<<"$out"; then
    ok=0
fi
report "(l) a root-manifest change selects the crates that inherit its version" "$ok" "$out"

# ── (m) a change with no breaking change passes ──────────────────────────────
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
CARGO_SEMVER_EXIT=0 run_case m 0.10.0 0.5.0 0.10.0 0.5.1
out=$(cat "$TMP_ROOT/m.out")
ok=1
if [[ "$(cat "$TMP_ROOT/m.exit")" == "0" ]] \
    && grep -qF 'velo: ok, cargo-semver-checks accepts 0.10.0 against 0.10.0' <<<"$out" \
    && grep -qF 'velo-ext: ok, cargo-semver-checks accepts 0.5.1 against 0.5.0' <<<"$out"; then
    ok=0
fi
report "(m) a change with no breaking change passes" "$ok" "$out"

# ── (n) the inline form of an inherited version is selected too ─────────────
# Cargo accepts `version = { workspace = true }` as well as
# `version.workspace = true`; a root-only change must select either.
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
INLINE_WS=1 run_case n 0.11.0 0.5.0 0.10.0 0.5.0 base
out=$(cat "$TMP_ROOT/n.out")
ok=1
if [[ "$(cat "$TMP_ROOT/n.exit")" == "1" ]] \
    && grep -qF 'Checking velo against 0.10.0' <<<"$out" \
    && grep -qF 'version on this change:   0.10.0' <<<"$out"; then
    ok=0
fi
report "(n) a root-manifest change selects a crate written with \`version = { workspace = true }\`" "$ok" "$out"

# ── (o) a pre-release is not the baseline ────────────────────────────────────
# sort -V ranks 0.11.0-rc.1 above 0.10.0, and a pre-release baseline would
# fail the parse check on every change to the crate. The baseline here has
# build metadata with a `-` in it, which is not a pre-release.
reset_index
publish velo 0.10.0+build-1 0.11.0-rc.1
publish velo-ext 0.5.0
run_case o 0.10.0 0.6.0 0.11.0 0.6.0
out=$(cat "$TMP_ROOT/o.out")
ok=1
if [[ "$(cat "$TMP_ROOT/o.exit")" == "0" ]] \
    && grep -qF 'version bumped 0.10.0 -> 0.11.0' <<<"$out"; then
    ok=0
fi
report "(o) a pre-release is not the baseline" "$ok" "$out"

# ── (p) a velo requirement on another minor fails, even under semver:skip ───
# velo-hub's API names velo types, so its velo requirement must move with the
# workspace version. The label skips the API check, not this invariant.
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
VELO_REQ=0.10.0 SEMVER_SKIP=true run_case p 0.10.0 0.5.0 0.11.0 0.5.0
out=$(cat "$TMP_ROOT/p.out")
ok=1
if [[ "$(cat "$TMP_ROOT/p.exit")" == "1" ]] \
    && grep -qF 'does not match the workspace version 0.11.0' <<<"$out"; then
    ok=0
fi
report "(p) a velo requirement on another minor fails, even with semver:skip" "$ok" "$out"

# ── (q) a velo requirement on the workspace minor passes ────────────────────
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
VELO_REQ=0.11.0 CARGO_SEMVER_EXIT=0 run_case q 0.10.0 0.5.0 0.11.0 0.5.0
out=$(cat "$TMP_ROOT/q.out")
ok=1
if [[ "$(cat "$TMP_ROOT/q.exit")" == "0" ]] \
    && grep -qF 'velo requirement 0.11.0 tracks workspace version 0.11.0' <<<"$out"; then
    ok=0
fi
report "(q) a velo requirement on the workspace minor passes" "$ok" "$out"

# ── (r) an exact velo requirement fails ─────────────────────────────────────
# `=` would hold every velo-hub user on one velo patch.
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
VELO_REQ==0.11.0 run_case r 0.10.0 0.5.0 0.11.0 0.5.0
out=$(cat "$TMP_ROOT/r.out")
ok=1
if [[ "$(cat "$TMP_ROOT/r.exit")" == "1" ]] \
    && grep -qF 'must be a caret requirement' <<<"$out"; then
    ok=0
fi
report "(r) an exact velo requirement fails" "$ok" "$out"

# ── (s)-(w) other spellings of a stale velo requirement fail ──────────────
# The check must read every form Cargo accepts, or fail closed; a stale
# requirement written another way must never pass silently.
stale_case() {
    local name="$1" block="$2" expect="$3"
    reset_index
    publish velo 0.10.0
    publish velo-ext 0.5.0
    VELO_DEP_BLOCK="$block" VELO_HUB="${4:-0}" SEMVER_SKIP=true run_case "$name" 0.10.0 0.5.0 0.11.0 0.5.0
    out=$(cat "$TMP_ROOT/$name.out")
    ok=1
    if [[ "$(cat "$TMP_ROOT/$name.exit")" == "1" ]] && grep -qF "$expect" <<<"$out"; then
        ok=0
    fi
    report "($name) a stale velo requirement as $5 fails" "$ok" "$out"
}
stale_case s '[workspace.dependencies.velo]\npath = "lib/velo"\nversion = "0.10.0"' 'does not match the workspace version 0.11.0' 0 'a sub-table'
stale_case t '[workspace.dependencies]\nvelo.path = "lib/velo"\nvelo.version = "0.10.0"' 'does not match the workspace version 0.11.0' 0 'dotted keys'
stale_case u '[workspace.dependencies] # deps\nvelo = { path = "lib/velo", version = "0.10.0" }' 'does not match the workspace version 0.11.0' 0 'a table header with a comment'
# (v): the real version comes first on the line; the comment must not win.
stale_case v '[workspace.dependencies]\nvelo = { path = "lib/velo", version = "0.10.0" } # was version = "0.11.0"' 'does not match the workspace version 0.11.0' 0 'a line with a comment'
stale_case w '[workspace.dependencies]\n"velo" = { path = "lib/velo", version = "0.10.0" }' 'could not find the velo requirement' 1 'a form the check cannot read, with a crate that inherits it'
# The comment holds the only version: without comment stripping the check
# would read 0.11.0 there and pass a requirement that has no version.
stale_case x '[workspace.dependencies]\nvelo = { path = "lib/velo" } # version = "0.11.0"' 'could not find the velo requirement' 1 'a version only in a comment'
stale_case y '[ workspace.dependencies ]\nvelo = { path = "lib/velo", version = "0.10.0" }' 'does not match the workspace version 0.11.0' 0 'a table header with spaces'

# A requirement line commented out above the real one must not be read.
stale_case z '[workspace.dependencies]\n# velo = { path = "lib/velo", version = "0.11.0" }\nvelo = { path = "lib/velo", version = "0.10.0" }' 'does not match the workspace version 0.11.0' 0 'a line under a commented-out one'
# An inheritor in dotted form also makes an unreadable requirement fail.
VELO_HUB_DOTTED=1 stale_case za '[workspace.dependencies]\n"velo" = { path = "lib/velo", version = "0.10.0" }' 'could not find the velo requirement' 1 'a form the check cannot read, with a dotted inheritor'

# ── (zb) an explicit caret and a pre-release workspace version pass ──────────
reset_index
publish velo 0.10.0
publish velo-ext 0.5.0
VELO_DEP_BLOCK='[workspace.dependencies]\nvelo = { path = "lib/velo", version = "^0.11.0" }' SEMVER_SKIP=true run_case zb 0.10.0 0.5.0 0.11.0-rc.1 0.5.0
out=$(cat "$TMP_ROOT/zb.out")
ok=1
if [[ "$(cat "$TMP_ROOT/zb.exit")" == "0" ]] \
    && grep -qF 'velo requirement 0.11.0 tracks workspace version 0.11.0-rc.1' <<<"$out"; then
    ok=0
fi
report "(zb) an explicit caret against a pre-release workspace version passes" "$ok" "$out"

# ── (zc)-(zf) a release line is checked against its own published versions ──
# A release branch such as release/0.10 ships 0.10.x patches after 0.11.0 is
# on crates.io. Against the newest version overall, every such patch reads as
# "below the published version", so the baseline is the newest published
# version with the change's own major.minor.
reset_index
publish velo 0.10.0 0.11.0
publish velo-ext 0.5.0
CARGO_SEMVER_EXIT=0 run_case zc 0.10.0 0.5.0 0.10.1 0.5.0
out=$(cat "$TMP_ROOT/zc.out")
ok=1
if [[ "$(cat "$TMP_ROOT/zc.exit")" == "0" ]] \
    && grep -qF 'Checking velo against 0.10.0' <<<"$out" \
    && grep -qF 'velo: ok, cargo-semver-checks accepts 0.10.1 against 0.10.0' <<<"$out" \
    && grep -qF -- '--package velo --baseline-version 0.10.0' "$CARGO_ARGS_LOG"; then
    ok=0
fi
report "(zc) a patch on a release line is checked against its own line" "$ok" "$out"

# A breaking change cannot ship on a line whose next minor is already out.
reset_index
publish velo 0.10.0 0.11.0
publish velo-ext 0.5.0
run_case zd 0.10.0 0.5.0 0.10.1 0.5.0
out=$(cat "$TMP_ROOT/zd.out")
ok=1
if [[ "$(cat "$TMP_ROOT/zd.exit")" == "1" ]] \
    && grep -qF 'latest published version: 0.10.0' <<<"$out" \
    && grep -qF '0.11.0 is already published, so the 0.10 line cannot take a breaking change' <<<"$out"; then
    ok=0
fi
report "(zd) a breaking change on a release line fails against that line" "$ok" "$out"

# A version below one already published in its own line is still a bad merge.
reset_index
publish velo 0.10.0 0.10.1 0.11.0
publish velo-ext 0.5.0
CARGO_SEMVER_EXIT=0 run_case ze 0.10.0 0.5.0 0.10.0 0.5.0
out=$(cat "$TMP_ROOT/ze.out")
ok=1
if [[ "$(cat "$TMP_ROOT/ze.exit")" == "1" ]] \
    && grep -qF 'is below its latest published version 0.10.1' <<<"$out"; then
    ok=0
fi
report "(ze) a version below a published version of its own line fails" "$ok" "$out"

# main, on a minor nothing has published yet, is checked against the newest
# version below it, even when an older line published a patch later.
reset_index
publish velo 0.10.0 0.11.0 0.10.1
publish velo-ext 0.5.0
run_case zf 0.12.0 0.6.0 0.12.0 0.6.0
out=$(cat "$TMP_ROOT/zf.out")
ok=1
if [[ "$(cat "$TMP_ROOT/zf.exit")" == "0" ]] \
    && grep -qF 'version bumped 0.11.0 -> 0.12.0' <<<"$out"; then
    ok=0
fi
report "(zf) an unpublished minor is checked against the newest version below it" "$ok" "$out"

echo ""

echo "passed: $pass_count, failed: $fail_count"
[[ "$fail_count" -eq 0 ]]
