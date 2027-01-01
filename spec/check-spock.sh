#!/usr/bin/env bash
set -euo pipefail

version=0.22.0
bin=${SPOCK_BIN:-$(command -v spock || true)}
# Another version on PATH is fine: the pinned one is used instead.
if [[ -z "${SPOCK_BIN:-}" && ( -z "$bin" || "$("$bin" --version 2>/dev/null)" != "spock $version" ) ]]; then
    cache=${XDG_CACHE_HOME:-$HOME/.cache}/spock/$version
    bin=$cache/spock
    if [[ ! -x "$bin" ]]; then
        case "$(uname -s)-$(uname -m)" in
            Linux-x86_64)
                triple=x86_64-unknown-linux-musl
                sha=2b94efb4002632d8218c001de8b9f19d88dcb10ae608737872704992b59caa01 ;;
            Linux-aarch64)
                triple=aarch64-unknown-linux-musl
                sha=aa1bdf397fd90bfd64edc14882d3ad339587e8e14dc606731ad4890c09cc4aed ;;
            Darwin-arm64)
                triple=aarch64-apple-darwin
                sha=cb58dde2b754d54b3ef20402a30f5d6d0300daa993e6a028bc938d2b41148fa0 ;;
            Darwin-x86_64)
                triple=x86_64-apple-darwin
                sha=e35221e5e6fb1318311ce0ac087ed11340989dcf2ba9f49d5c59747245591226 ;;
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
