#!/usr/bin/env bash
set -euo pipefail

version=0.20.0
bin=${SPOCK_BIN:-$(command -v spock || true)}
# Another version on PATH is fine: the pinned one is used instead.
if [[ -z "${SPOCK_BIN:-}" && ( -z "$bin" || "$("$bin" --version 2>/dev/null)" != "spock $version" ) ]]; then
    cache=${XDG_CACHE_HOME:-$HOME/.cache}/spock/$version
    bin=$cache/spock
    if [[ ! -x "$bin" ]]; then
        case "$(uname -s)-$(uname -m)" in
            Linux-x86_64)
                triple=x86_64-unknown-linux-musl
                sha=1a340d6e62b2861c67018a0dba00c7e1afe1aaca6a65d5e81927e3b14e1d0151 ;;
            Linux-aarch64)
                triple=aarch64-unknown-linux-musl
                sha=910fc671e42103ea1623d83df58a1ee0df08b1677aef2236a6e3f6d60daf9fc0 ;;
            Darwin-arm64)
                triple=aarch64-apple-darwin
                sha=3de22befdc92687bcd90a7bc61b884babae7e89f07fba2b0e5b7a50f7125d84b ;;
            Darwin-x86_64)
                triple=x86_64-apple-darwin
                sha=3a9839ef5301e7b1cee0e3086492eef687cde2a7380cf34c754323db06cae3bd ;;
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
