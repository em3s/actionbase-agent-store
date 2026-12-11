#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 NEW_OUTPUT_BINARY" >&2
    exit 2
fi

adapter=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
parent=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd -P)
output="$parent/$(basename -- "$1")"
if [ -e "$output" ] || [ -L "$output" ]; then
    echo "The output path already exists." >&2
    exit 2
fi

umask 077
build=$(mktemp -d "$parent/.zeroclaw-native.XXXXXX")
trap 'rm -rf -- "$build"' EXIT
trap 'exit 1' HUP INT TERM

revision=6c78ba59bce6a3d5079cf0c0310488770e264ad4
archive="$build/source.tar.gz"
curl -fLsS --retry 2 "https://codeload.github.com/zeroclaw-labs/zeroclaw/tar.gz/$revision" -o "$archive"
python3 - "$archive" "$build" "zeroclaw-$revision" <<'PY'
import hashlib
from pathlib import PurePosixPath
import sys
import tarfile

archive, directory, root = sys.argv[1:]
with open(archive, "rb") as stream:
    if hashlib.file_digest(stream, "sha256").hexdigest() != "135c8bd8315bf53b88388a06d67ed13cb41a02e5fb01d52051be8fc173be67cf":
        raise SystemExit("ZeroClaw archive checksum mismatch.")


def filter_source(member, path):
    parts = PurePosixPath(member.name).parts
    if not parts or parts[0] != root or ".." in parts:
        raise tarfile.FilterError("Unexpected ZeroClaw archive path.")
    return tarfile.data_filter(member, path)


with tarfile.open(archive, "r:gz") as source:
    source.extractall(directory, filter=filter_source)
PY

cd "$build/zeroclaw-$revision"
export GIT_CEILING_DIRECTORIES="$build"
git apply --check "$adapter/session.patch"
git apply "$adapter/session.patch"
git apply --check "$adapter/progress.patch"
git apply "$adapter/progress.patch"
CARGO_TARGET_DIR="$build/target" CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
    cargo +1.96.0 build --locked --no-default-features --features agent-runtime --bin zeroclaw
artifact="$build/target/debug/zeroclaw"
chmod 755 "$artifact"
python3 -c 'import os, sys; os.link(sys.argv[1], sys.argv[2])' "$artifact" "$output"
