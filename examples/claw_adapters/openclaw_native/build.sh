#!/bin/sh
set -eu

if [ "$#" -ne 1 ] || [ -e "$1" ]; then
    echo "Usage: $0 NEW_OUTPUT_DIRECTORY" >&2
    exit 2
fi

node_path=$(node -p 'process.execPath')
"$node_path" -e 'const [major, minor] = process.versions.node.split(".").map(Number); if (major < 24 || (major === 24 && minor < 16)) process.exit(1)'
source_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
parent=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd)
output="$parent/$(basename -- "$1")"
build=$(mktemp -d "$parent/.openclaw-native.XXXXXX")
trap 'rm -rf -- "$build"' EXIT
trap 'exit 1' HUP INT TERM

archive="$build/openclaw-2026.12.7.tgz"
curl -fLsS --retry 2 'https://registry.npmjs.org/openclaw/-/openclaw-2026.12.7.tgz' -o "$archive"
printf '%s  %s\n' 'd8f21e3785e811af71cc787e9a0d975f9e2ec5a2d4ce99db4b2b0378fab1542d428a9afe4f7fe545630d3659a54038d91212876c7b6b53b977341328e22e8255' "$archive" | shasum -a 512 -c -
npm install --prefix "$build/runtime" --ignore-scripts --no-audit --no-fund "$archive"
cp "$source_dir/runner.mjs" "$source_dir/snapshot.mjs" "$build/"
printf '%s\n' "$node_path" > "$build/node-path"
cat > "$build/openclaw-native" <<'LAUNCHER'
#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
IFS= read -r node < "$root/node-path"
exec "$node" "$root/runner.mjs" "$root/runtime/node_modules/openclaw/dist"
LAUNCHER
chmod 755 "$build/openclaw-native"
mv -- "$build" "$output"
trap - EXIT
