#!/usr/bin/env bash
# Type-check what is released for macOS, on Linux.
#
# No check before a release compiles for macOS: the first to do it are the wheel
# builds of release-wheels.yml, when the crates are already on crates.io. 7.1.0 was
# published that way with a type error only macOS has: a dependency that exists only
# there (objc2) brings trait implementations that made an inferred type ambiguous.
#
# `cargo check` needs no macOS SDK for Rust code. The C code of the dependencies does,
# so a stand-in compiler writes empty objects for it; nothing is linked. An error in
# C code or at link time is therefore not found here.
#
# Prerequisite (one-time): rustup target add aarch64-apple-darwin
# Usage: scripts/ci/check_macos_types.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

TARGET=aarch64-apple-darwin
STUBS="$(mktemp -d)"
trap 'rm -rf "$STUBS"' EXIT

# The `cc` crate asks a compiler for its family with `-E`; the host's answers that.
cat > "$STUBS/cc" <<'STUB'
#!/usr/bin/env bash
for arg in "$@"; do
    case "$arg" in -E | --version | -v | -dumpmachine) exec cc "$@" ;; esac
done
while [ $# -gt 0 ]; do
    if [ "$1" = -o ]; then mkdir -p "$(dirname "$2")"; : > "$2"; fi
    shift
done
STUB
cat > "$STUBS/ar" <<'STUB'
#!/usr/bin/env bash
for arg in "$@"; do
    case "$arg" in *.a) [ -e "$arg" ] || printf '!<arch>\n' > "$arg" ;; esac
done
STUB
chmod +x "$STUBS/cc" "$STUBS/ar"

export CC_aarch64_apple_darwin="$STUBS/cc" CXX_aarch64_apple_darwin="$STUBS/cc"
export AR_aarch64_apple_darwin="$STUBS/ar"
export PYO3_NO_PYTHON=1 PYO3_CROSS_PYTHON_VERSION=3.12

# One call per wheel, as release-wheels.yml builds them: together, cargo would unite
# their features. The first also takes the crate and the command-line tool.
for packages in \
    "-p uni-python -p uni-db -p uni-cli" \
    "-p uni-python-onnx" \
    "-p uni-python-metal" \
    "-p uni-python-onnx-metal"; do
    echo "==> $packages"
    # shellcheck disable=SC2086 # a list of arguments
    cargo check --locked --target "$TARGET" $packages
done
