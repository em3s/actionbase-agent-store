#!/bin/sh
set -eu

if [ "$#" -ne 1 ] || [ -e "$1" ]; then
    echo "Usage: $0 NEW_OUTPUT_DIRECTORY" >&2
    exit 2
fi

source_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
parent=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd)
output="$parent/$(basename -- "$1")"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
trap 'exit 1' HUP INT TERM
archive="$scratch/hermes-v1.0.0.tgz"
curl -fLsS --retry 2 'https://codeload.github.com/NousResearch/hermes-agent/tar.gz/refs/tags/v1.0.0' -o "$archive"
printf '%s  %s\n' 'e3f586ad2fa3fb701b945c900c15c2d78db439b18492da530fc31dff209e4098' "$archive" | shasum -a 256 -c -
mkdir "$output"
mkdir "$output/runtime"
tar -xzf "$archive" --strip-components 1 -C "$output/runtime"
(cd "$output/runtime" && uv sync --frozen --no-dev --python "${HERMES_NATIVE_PYTHON:-3.14}")
cp "$source_dir/runner.py" "$output/"
cat > "$output/hermes-native" <<'LAUNCHER'
#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec "$root/runtime/.venv/bin/python" -I "$root/runner.py"
LAUNCHER
chmod 755 "$output/hermes-native"
