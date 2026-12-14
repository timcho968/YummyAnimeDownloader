#!/bin/bash
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"

cd "$DIR/web"
trunk build --release

cd "$DIR"
if [ -d "$DIR/.toolchain/target" ]; then
    export CARGO_TARGET_DIR="$DIR/.toolchain/target"
else
    export CARGO_TARGET_DIR="$DIR/target"
fi
cargo clean -p yummy-server
cargo build --release -p yummy-server

BIN="$CARGO_TARGET_DIR/release/yummy"
if [ ! -x "$BIN" ]; then
    echo "[ERROR] binary not found: $BIN" >&2
    exit 1
fi

PKG="$DIR/dist/package-linux"
rm -rf "$PKG"
mkdir -p "$PKG"
cp "$BIN" "$PKG/yummy"
cp "$DIR/README.md" "$PKG/README.txt"
cp "$DIR/LICENSE" "$PKG/LICENSE"
mkdir -p "$DIR/dist"
tar -czf "$DIR/dist/yummy-linux-x86_64.tar.gz" -C "$PKG" .

echo "Build complete: $DIR/dist/yummy-linux-x86_64.tar.gz"
