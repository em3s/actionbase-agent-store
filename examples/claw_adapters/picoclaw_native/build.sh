#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT" >&2
    exit 2
fi

adapter=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
output_dir=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd)
output="$output_dir/$(basename -- "$1")"
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/picoclaw-native.XXXXXX")
artifact=''
cleanup() {
    rm -rf -- "$build_dir"
    if [ -n "$artifact" ]; then
        rm -f -- "$artifact"
    fi
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

archive="$build_dir/picoclaw.tar.gz"
curl -fLsS --retry 2 https://codeload.github.com/sipeed/picoclaw/tar.gz/refs/tags/v0.3.1 -o "$archive"
printf '%s  %s\n' 'df66f2f9a6fecf6f1396311b4a7881afc34d5f4209e2bebd6d91fb2b142d78d0' "$archive" | shasum -a 256 -c -
tar -xzf "$archive" --strip-components 1 -C "$build_dir"

cd "$build_dir"
patch -p1 -F 0 < "$adapter/session.patch"
mkdir agent-store-runner
cp "$adapter/main.go" agent-store-runner/main.go
artifact=$(mktemp "$output_dir/.picoclaw-native.XXXXXX")
GOTOOLCHAIN=go1.25.11 "${GO:-go}" build -mod=readonly -trimpath -buildvcs=false -o "$artifact" ./agent-store-runner
chmod 755 "$artifact"
mv -f -- "$artifact" "$output"
artifact=''
