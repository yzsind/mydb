#!/usr/bin/env bash
# Build an optional, workload-trained Linux server. Keep all intermediate
# files in a fresh, private directory belonging to this invocation.
set -euo pipefail
umask 077

usage() {
    cat <<'USAGE'
Run from the repository root on Linux x86_64 with the pinned toolchain.
Install llvm-tools-preview or set LLVM_PROFDATA to the matching llvm-profdata.
Use a new, private working directory on an executable filesystem.

    work=$(mktemp -d /tmp/mydb/feedback-XXXXXXXX)
    bash scripts/build_linux_pgo.sh generate "$work"

Train "$work/wodenbase-instrumented" on representative traffic in an isolated
instance. Let it exit cleanly, keeping the generated profiles in "$work/trainraw".

    bash scripts/build_linux_pgo.sh use "$work"

The resulting binary is "$work/wodenbase-pgo". Only use profiles from your
own training run. Keep the directory, source and toolchain fixed between passes.
USAGE
}

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

if [[ ${1:-} == --help ]]; then usage; exit 0; fi
if [[ $# != 2 || ( $1 != generate && $1 != use ) ]]; then usage >&2; exit 2; fi
[[ $(uname -sm) == 'Linux x86_64' ]] || fail 'Requires Linux x86_64'
[[ -f Cargo.lock && -f src/main.rs && -f src/lib.rs ]] || fail 'Run from the repository root'
work=$(cd "$2" && pwd -P)
[[ $work == /tmp/mydb/* && $work != *[[:space:]]* && -O $work && $(stat -c %a "$work") == 700 ]] ||
    fail 'Use a private mktemp directory under /tmp/mydb'
export TMPDIR="$work" LC_ALL=C
export CARGO_TARGET_DIR="$work/target"
# Keep "cargo clean" within our own target, including with a custom user
# build directory in Cargo's configuration.
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
wrapper="$work/driver-generate"
export RUSTC_WORKSPACE_WRAPPER="$wrapper"

source_identity() {
    rustc -vV
    sha256sum Cargo.lock Cargo.toml
    find src -type f -name '*.rs' -print0 | sort -z | xargs -0 sha256sum
}

if [[ $1 == generate ]]; then
    [[ -z $(find "$work" -mindepth 1 -maxdepth 1 -print -quit) ]] ||
        fail 'The generation directory must be empty'
    mkdir "$work/trainraw" "$CARGO_TARGET_DIR"
    source_identity > "$work/sources"
    flags=("-Cprofile-generate=$work/trainraw")
    output=wodenbase-instrumented
else
    [[ -x $work/wodenbase-instrumented && -d $CARGO_TARGET_DIR && ! -L $CARGO_TARGET_DIR ]] ||
        fail 'Missing instrumented build in this directory'
    [[ ! -e $work/wodenbase-pgo ]] || fail 'Use a fresh directory for a new build'
    source_identity | cmp -s "$work/sources" - || fail 'Source or compiler changed since training'
    shopt -s nullglob
    profiles=("$work"/trainraw/*.profraw)
    (( ${#profiles[@]} )) || fail 'No training counters found. Shut down the instrumented server cleanly.'
    sysroot=$(rustc --print sysroot)
    host=$(rustc -vV | awk '/^host: /{print $2}')
    tool=${LLVM_PROFDATA:-"$sysroot/lib/rustlib/$host/bin/llvm-profdata"}
    export LD_LIBRARY_PATH="$sysroot/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    "$tool" merge -o "$work/general.profdata" "${profiles[@]}"
    "$tool" show "$work/general.profdata"
    sha256sum "$work/general.profdata"
    flags=("-Cprofile-use=$work/general.profdata" "-Cllvm-args=-split-machine-functions")
    output=wodenbase-pgo
fi

# Cargo hashes the workspace wrapper path into crate metadata. Keep that
# path unchanged, and explicitly rebuild the root package for the use pass.
{
    echo '#!/usr/bin/env bash'
    echo 'set -euo pipefail'
    printf 'feedback_flags=('
    printf ' %q' "${flags[@]}"
    printf ')\n'
    cat <<'DRIVER'
rustc=$1
shift
if [[ " $* " == *" --crate-name wodenbase "* ]]; then
    exec "$rustc" "$@" "${feedback_flags[@]}"
fi
exec "$rustc" "$@"
DRIVER
} > "$wrapper"
chmod 700 "$wrapper"
if [[ $1 == use ]]; then
    cargo clean --release --locked -p wodenbase
fi
cargo build --locked --release --bin wodenbase
binary="$CARGO_TARGET_DIR/release/wodenbase"

if [[ $1 == use ]]; then
    # A different crate hash can silently discard the training profile.
    # Cross-check the names of live code symbols. Some disappear after
    # inlining, function splitting or dead-code elimination.
    symbols() {
        nm --defined-only -P "$1" | awk '$2 ~ /^[tT]$/ && $1 ~ /^_ZN9wodenbase/ {
            sub(/E[.]llvm[.][0-9]+$/, "E", $1)
            print $1
        }' | sort -u
    }
    symbols "$work/wodenbase-instrumented" > "$work/generated.symbols"
    symbols "$binary" > "$work/used.symbols"
    comm -12 "$work/generated.symbols" "$work/used.symbols" > "$work/shared.symbols"
    wc -l "$work"/*.symbols
    (( 2 * $(wc -l < "$work/shared.symbols") > $(wc -l < "$work/used.symbols") )) ||
        fail 'Low symbol overlap. Check compiler options and the training build.'
    if nm "$binary" | grep '__llvm_profile_runtime' > /dev/null; then
        fail 'Instrumented binary still present after the use pass'
    fi
fi
cp "$binary" "$work/$output"
sha256sum "$work/$output"
