#!/bin/bash
# Build a static libolm for a given macOS architecture and minimum macOS version,
# for use with `OLM_PREFIX=... ./build.sh`. The resulting bridge binary does not
# need Homebrew or libolm installed on the Mac it runs on.
#
# Usage: ./build-olm.sh <x86_64|arm64> <min-macos-version> [prefix]
# Example: ./build-olm.sh x86_64 15.0
set -euo pipefail

OLM_VERSION=3.2.16
OLM_SHA256=1e90f9891009965fd064be747616da46b232086fe270b77605ec9bda34272a68

if [[ $# -lt 2 ]]; then
	echo "Usage: $0 <x86_64|arm64> <min-macos-version> [prefix]" >&2
	exit 1
fi
arch=$1
minos=$2
case $arch in
	x86_64|arm64) ;;
	*) echo "Unsupported architecture: $arch (use x86_64 or arm64)" >&2; exit 1 ;;
esac
prefix=${3:-$(cd "$(dirname "$0")" && pwd)/build/olm-$OLM_VERSION-$arch-macos$minos}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

echo "Downloading libolm $OLM_VERSION"
curl -fsSL -o "$tmp/olm.tar.gz" \
	"https://gitlab.matrix.org/matrix-org/olm/-/archive/$OLM_VERSION/olm-$OLM_VERSION.tar.gz"
echo "$OLM_SHA256  $tmp/olm.tar.gz" | shasum -a 256 -c - >/dev/null
tar -xzf "$tmp/olm.tar.gz" -C "$tmp"
src="$tmp/olm-$OLM_VERSION"

# libolm 3.2.16's List::operator= assigns through a const pointer. The template is
# never instantiated, but newer clang reports it as an error under -Werror.
list_hh="$src/include/olm/list.hh"
sed -i '' \
	-e 's/T \* const other_pos = other._data;/T const * other_pos = other._data;/' \
	-e 's/\*this_pos = \*other;/*this_pos = *other_pos;/' \
	"$list_hh"
grep -q 'T const \* other_pos = other._data;' "$list_hh" || { echo "Failed to patch $list_hh" >&2; exit 1; }

echo "Building static libolm for $arch (macOS $minos+)"
make -C "$src" static -j"$(sysctl -n hw.ncpu)" \
	CC="clang -arch $arch -mmacosx-version-min=$minos" \
	CXX="clang++ -arch $arch -mmacosx-version-min=$minos" >/dev/null

# Only replace libolm's own files, so a shared prefix keeps everything else.
mkdir -p "$prefix/lib" "$prefix/include"
cp "$src/build/libolm.a" "$prefix/lib/libolm.a"
rm -rf "$prefix/include/olm"
cp -R "$src/include/olm" "$prefix/include/olm"

echo "Done. Build the bridge with:"
echo "  OLM_PREFIX=$prefix ./build.sh"
