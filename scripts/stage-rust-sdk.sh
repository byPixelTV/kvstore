#!/usr/bin/env bash
set -euo pipefail

version=${1:?Pass the SDK version to package}
destination=${2:?Pass a new directory for the staged Rust SDK}
source="$(dirname "$0")/../sdk/rust"

mkdir -- "$destination"
cp -R "$source"/{Cargo.lock,LICENSE,README.md,build.rs,proto,src,tests} "$destination/"
awk -v version="$version" '
  /^\[/ { in_package = ($0 == "[package]") }
  in_package && /^[[:space:]]*version[[:space:]]*=/ {
    $0 = "version = \"" version "\""
    found = 1
  }
  { print }
  END { if (!found) exit 1 }
' "$source/Cargo.toml" > "$destination/Cargo.toml"

cargo update --workspace --manifest-path "$destination/Cargo.toml"
