#!/usr/bin/env bash
# Runs h2spec (generic, http2 and hpack sections, strict) against the h2spec/
# harness, which serves grpc_sans_io::Server over TCP.
#
# Env: H2SPEC_PORT (default 8080), H2SPEC_VERSION (default v2.6.0).
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
version="${H2SPEC_VERSION:-v2.6.0}"
port="${H2SPEC_PORT:-8080}"
cache="$root/target/h2spec"
bin="$cache/h2spec-$version"

# Deliberate deviations (test ids such as http2/5.1/8), see h2spec/README.md;
# none at present. h2spec cannot skip test ids by itself, so excluded ids
# are filtered from the failure list below.
excluded=(
)

if [ ! -x "$bin" ]; then
    mkdir -p "$cache"
    url="https://github.com/summerwind/h2spec/releases/download/$version/h2spec_linux_amd64.tar.gz"
    echo "downloading $url"
    tmp="$(mktemp -d)"
    curl -fsSL "$url" -o "$tmp/h2spec.tar.gz"
    tar -xzf "$tmp/h2spec.tar.gz" -C "$tmp" h2spec
    mv "$tmp/h2spec" "$bin"
    rm -rf "$tmp"
fi

cargo build --release --quiet --manifest-path "$root/Cargo.toml" -p grpc-sans-io-h2spec
"$root/target/release/grpc-sans-io-h2spec" "127.0.0.1:$port" &
server=$!
trap 'kill $server 2>/dev/null || true' EXIT

for _ in $(seq 50); do
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && break
    sleep 0.1
done

report="$cache/report.xml"
rm -f "$report"
set +e
"$bin" -h 127.0.0.1 -p "$port" -o 5 --strict -j "$report" generic http2 hpack
status=$?
set -e

if [ "$status" -eq 0 ]; then
    exit 0
fi
[ -s "$report" ] || exit "$status"

# Failed test ids from h2spec's JUnit report: "<section>/<number>", the
# number counting the test cases of the section from 1 (as h2spec prints).
mapfile -t failed < <(python3 - "$report" <<'PY'
import sys, xml.etree.ElementTree as ET
for suite in ET.parse(sys.argv[1]).iter("testsuite"):
    for i, tc in enumerate(suite.iter("testcase"), 1):
        if tc.find("failure") is not None or tc.find("error") is not None:
            print(f"{suite.get('package')}/{i}")
PY
)
unexpected=()
for id in "${failed[@]}"; do
    skip=0
    for ex in "${excluded[@]}"; do
        [ "$id" = "$ex" ] && skip=1
    done
    [ "$skip" -eq 0 ] && unexpected+=("$id")
done
if [ "${#failed[@]}" -gt 0 ] && [ "${#unexpected[@]}" -eq 0 ]; then
    echo "h2spec: only excluded tests failed (${failed[*]})"
    exit 0
fi
echo "h2spec: unexpected failures: ${unexpected[*]}"
exit 1
