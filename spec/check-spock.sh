#!/usr/bin/env bash
set -euo pipefail

version=0.18.0
bin=${SPOCK_BIN:-$(command -v spock || true)}
# Another version on PATH is fine: the pinned one is used instead.
if [[ -z "${SPOCK_BIN:-}" && ( -z "$bin" || "$("$bin" --version 2>/dev/null)" != "spock $version" ) ]]; then
    cache=${XDG_CACHE_HOME:-$HOME/.cache}/spock/$version
    bin=$cache/spock
    if [[ ! -x "$bin" ]]; then
        case "$(uname -s)-$(uname -m)" in
            Linux-x86_64)
                triple=x86_64-unknown-linux-musl
                sha=f7ae5ca79a7386361ebc39b60920ed438e6a8679867cfeaae2e8efba856f08ee ;;
            Linux-aarch64)
                triple=aarch64-unknown-linux-musl
                sha=a376ca271aed22c96e4f0fa9ac8600385dcd2c19b7c4e568f46ba27d8978a972 ;;
            Darwin-arm64)
                triple=aarch64-apple-darwin
                sha=cb3fd0a39edd98c1d041ace0ef5afedc836e6079f7145d88aea2ce55d37ec4c0 ;;
            Darwin-x86_64)
                triple=x86_64-apple-darwin
                sha=ba2502f7e40ccceae4c48b4b1503f4e3addae9ec8d038f0e507ed60f7f79dab5 ;;
            *) echo "Set SPOCK_BIN to a spock $version executable" >&2; exit 1 ;;
        esac
        mkdir -p "$cache"
        tmp=$(mktemp -d "$cache/.install.XXXXXXXX")
        trap 'rm -rf "$tmp"' EXIT
        asset=spock-$triple.tar.gz
        echo "Installing spock $version from $asset"
        curl -fsSL "https://github.com/leostera/spock/releases/download/v$version/$asset" -o "$tmp/$asset"
        echo "$sha  $tmp/$asset" | shasum -a 256 -c -
        tar -xzf "$tmp/$asset" -C "$tmp" spock
        chmod 0755 "$tmp/spock"
        mv "$tmp/spock" "$bin"
    fi
fi

actual=$("$bin" --version)
if [[ "$actual" != "spock $version" ]]; then
    echo "Expected spock $version, got $actual" >&2
    exit 1
fi

# Go runs tests from the package directory.
if [[ "$bin" == */* && "$bin" != /* ]]; then
    bin=$PWD/$bin
fi
cd "$(dirname "$0")"
SPOCK_BIN="$bin" go test -count=1 -v .
