# CI runs these recipes, so `just ci` locally matches what CI checks.

msrv := "1.85"
no_std_targets := "thumbv7em-none-eabihf aarch64-unknown-none"
fuzz_targets := "hpack_decode server_receive client_receive codec"

# List the recipes.
default:
    @just --list

# Everything CI checks except interop, h2spec and fuzz.
ci: fmt-check clippy test no-std docs features

# Library tests (with and without compression) and the code generator (needs protoc).
test:
    cargo test
    cargo test --features compression
    cargo test -p grpc-sans-io-build

# Lints for every crate of the workspace.
clippy:
    cargo clippy --workspace --all-features --all-targets -- -D warnings

# Format every crate.
fmt:
    cargo fmt --all
    cargo fmt --manifest-path fuzz/Cargo.toml

# Check formatting of every crate.
fmt-check:
    cargo fmt --all --check
    cargo fmt --manifest-path fuzz/Cargo.toml --check

# Build the library for bare-metal targets (rustup target add ...).
no-std:
    for t in {{no_std_targets}}; do \
        cargo build -p grpc-sans-io --target $t && \
        cargo build -p grpc-sans-io --target $t --features compression || exit 1; \
    done

# Build and test on the minimum supported Rust version.
msrv:
    cargo +{{msrv}} build -p grpc-sans-io --all-features
    cargo +{{msrv}} test -p grpc-sans-io
    cargo +{{msrv}} test -p grpc-sans-io --features compression

# Every feature combination builds without warnings (cargo-hack).
features:
    cargo hack check -p grpc-sans-io --feature-powerset --no-dev-deps

# API docs, failing on warnings.
docs:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features

# tonic against the crate over TCP, both directions (needs protoc).
interop:
    cargo run -p grpc-sans-io-interop

# HTTP/2 conformance via h2spec (downloads h2spec).
h2spec:
    ./scripts/h2spec.sh

# Run every cargo-fuzz target for `time` seconds (nightly, cargo-fuzz).
# Corpora start from the seeds in fuzz/seeds/.
fuzz time="30":
    cd fuzz && host=$(rustc +nightly -vV | sed -n 's/^host: //p') && \
    for t in {{fuzz_targets}}; do \
        mkdir -p corpus/$t && \
        cargo +nightly fuzz run --target $host $t corpus/$t seeds/$t -- -max_total_time={{time}} || exit 1; \
    done
