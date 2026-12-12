#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Explicit fallback for Linux hosts without a usable NIXL installation or
# wheel. Cargo never runs this script. Only the prefix goes to stdout.
#   NIXL_PREFIX=$(scripts/build-nixl.sh) && export NIXL_PREFIX
set -euo pipefail
exec 3>&1 1>&2
root=$(cd "$(dirname "$0")/.." && pwd)
target=$(realpath -m "${CARGO_TARGET_DIR:-$root/target}")/nixl
cd "$root"
mkdir -p "$target"
exec 4>"$target/build.lock"
flock 4

# Reuse the UCX pin, checksum, configure flags and rdma-core checks. Build
# with a private Cargo target so a regular UCX build stays static. Each
# shared UCX library needs an RPATH to its siblings, including libuct and
# libucm, or LD_LIBRARY_PATH can pull in part of a different installation.
jobs=${CARGO_BUILD_JOBS:-8}
if [[ -z ${UCX_DIR:-} ]]; then
    CARGO_TARGET_DIR="$target/ucx" CARGO_BUILD_JOBS="$jobs" \
        UCX_EXTRA_CONFIGURE="--enable-shared LDFLAGS=-Wl,--disable-new-dtags" \
        cargo build --locked -p ucx-rs --message-format=json-render-diagnostics >"$target/ucx.json"
    UCX_DIR=$(python3 - "$target/ucx.json" <<'PY'
import json, sys
for item in map(json.loads, open(sys.argv[1])):
    if item["reason"] == "build-script-executed" and "/ucx-rs#" in item["package_id"]:
        print(item["out_dir"] + "/ucx-install")
        break
else:
    sys.exit("Cargo did not report the ucx-rs build directory")
PY
    )
fi
ucx=$(realpath "$UCX_DIR")
lib=lib
if [[ ! -e "$ucx/lib/libucp.so" ]]; then lib=lib64; fi
if [[ ! -f "$ucx/$lib/libucp.so" || ! -f "$ucx/include/ucp/api/ucp.h" ]]; then
    echo "UCX_DIR needs shared UCX libraries under lib or lib64 and headers under include"
    exit 1
fi

# NIXL v1.6.0. The Meson wraps in this archive pin their own checksums.
commit=cf2461e0efd5839a975d325c92c317b827462745
digest=385c9f6619fb5fe9e9ea144373404903d1f197cc1dd86735babf96af11887ba8
archive="$target/$commit.tar.gz"
key=$( { cat "$root/scripts/build-nixl.sh"; echo "$ucx/$lib"; } | sha256sum | cut -c1-16)
work="$target/1.6.0-$key"
prefix="$work/prefix"
mkdir -p "$work"
cd "$work"
if [[ ! -e src/.prepared ]]; then
    if [[ ! -f "$archive" ]]; then
        curl -fsSL --retry 3 "https://codeload.github.com/ai-dynamo/nixl/legacy.tar.gz/$commit" -o "$archive.tmp"
        echo "$digest  $archive.tmp" | sha256sum --check
        mv "$archive.tmp" "$archive"
    fi
    echo "$digest  $archive" | sha256sum --check
    mkdir -p src
    tar -xzf "$archive" --strip-components=1 -C src

    # This release probes CUDA even with only UCX selected. Disable that
    # probe and etcd, and skip the Python, telemetry and test targets.
    # Taskflow is only used by plugins outside this build.
    sed -i -e '/^taskflow_proj = dependency/d' \
        -e "/^if cuda_lib_path == /,/^endif$/c cuda_dep = dependency('', required: false)" \
        -e "s/^etcd_dep = dependency(.*$/etcd_dep = dependency('', required: false)/" \
        -e "s|^  ucx_lib_path = ucx_path .*|  ucx_lib_path = ucx_path + '/$lib'|" src/meson.build
    sed -i "/^subdir('python')/d" src/src/bindings/meson.build
    sed -i '/^# Test utilities/,/^subdir(.bindings.)/{ /^subdir(.bindings.)/!d; }' src/src/meson.build
    sed -i "/^subdir('telemetry')/d" src/src/plugins/meson.build
    sed -i "s/^git_commit = .*/git_commit = '${commit:0:8}'/" src/src/utils/common/meson.build
    (cd src && meson subprojects download abseil-cpp asio tomlplusplus)
    touch src/.prepared
fi

if [[ ! -e build/build.ninja ]]; then
    meson setup build src --prefix="$prefix" --libdir=lib --wrap-mode=nodownload \
        --buildtype=release --strip -Doptimization=2 -Ducx_path="$ucx" \
        -Denable_plugins=UCX -Ddisable_gds_backend=true -Dwith_trace=false \
        -Dbuild_tests=false -Dbuild_examples=false -Dinstall_headers=false \
        -Dcpp_link_args="-Wl,--disable-new-dtags,-rpath,$prefix/lib,-rpath,$ucx/$lib"
fi
meson compile -C build -j "$jobs"
meson install -C build --tags runtime --no-rebuild --only-changed
test -f "$prefix/lib/libnixl_capi.so"
test -f "$prefix/lib/plugins/libplugin_UCX.so"
echo "$prefix" >&3
