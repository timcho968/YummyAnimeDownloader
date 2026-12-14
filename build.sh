#!/bin/bash
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"

cd "$DIR/web"
trunk build --release

cd "$DIR"
cargo clean -p yummy-server
cargo build --release -p yummy-server

BIN="$DIR/target/release/yummy"
if [ ! -x "$BIN" ]; then
    BIN="$DIR/.toolchain/target/release/yummy"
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
