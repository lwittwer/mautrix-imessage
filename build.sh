#!/bin/bash
# Build mautrix-imessage. Extra arguments are passed to `go build`.
#
# Optional environment variables (macOS):
#   GOARCH                     Target architecture (amd64 or arm64). When it differs
#                              from this Mac's, the build is cross-compiled; set
#                              OLM_PREFIX too (see build-olm.sh).
#   MACOSX_DEPLOYMENT_TARGET   Oldest macOS version the binary must run on, e.g. 15.0.
#                              It cannot be lower than the minimum macOS supported by
#                              the Go toolchain doing the build (macOS 12 for Go 1.26).
#   OLM_PREFIX                 Directory containing include/ and lib/libolm.a for the
#                              target, as produced by build-olm.sh. libolm is then
#                              linked statically instead of from Homebrew.
#   NO_HEIF=1                  Build without libheif even if it is installed.
#
# Setting GOARCH to another architecture, OLM_PREFIX or MACOSX_DEPLOYMENT_TARGET
# makes a portable build, which never links Homebrew's libheif automatically.
set -euo pipefail

build_tags=""
host_os=$(uname -s)
cross=false

if [[ $host_os == Darwin ]]; then
	host_arch=$(uname -m)
	target_goarch=${GOARCH:-$(go env GOARCH)}
	case $target_goarch in
		amd64) target_arch=x86_64 ;;
		arm64) target_arch=arm64 ;;
		*) echo "Unsupported GOARCH for macOS: $target_goarch" >&2; exit 1 ;;
	esac

	if [[ $target_arch != "$host_arch" ]]; then
		cross=true
		echo "Cross-compiling for $target_arch"
		export GOARCH=$target_goarch CGO_ENABLED=1
		export CC="clang -arch $target_arch" CXX="clang++ -arch $target_arch"
	fi
	if [[ -n ${MACOSX_DEPLOYMENT_TARGET:-} ]]; then
		echo "Targeting macOS $MACOSX_DEPLOYMENT_TARGET+"
		export MACOSX_DEPLOYMENT_TARGET
		# The Go build cache does not key on MACOSX_DEPLOYMENT_TARGET, so also pass
		# it in the cgo flags; otherwise cgo objects built for another macOS
		# version can be reused.
		export CGO_CFLAGS="-mmacosx-version-min=$MACOSX_DEPLOYMENT_TARGET ${CGO_CFLAGS:-}"
		export CGO_LDFLAGS="-mmacosx-version-min=$MACOSX_DEPLOYMENT_TARGET ${CGO_LDFLAGS:-}"
	fi

	if [[ -n ${OLM_PREFIX:-} ]]; then
		if [[ ! -f $OLM_PREFIX/lib/libolm.a ]]; then
			echo "OLM_PREFIX=$OLM_PREFIX has no lib/libolm.a (run ./build-olm.sh)" >&2
			exit 1
		fi
		if [[ $OLM_PREFIX == *"'"* ]]; then
			echo "OLM_PREFIX must not contain a single quote" >&2
			exit 1
		fi
		echo "Linking libolm statically from $OLM_PREFIX"
		# cgo splits these flags on spaces but honors quotes, so quote the paths.
		export CGO_CFLAGS="'-I$OLM_PREFIX/include' ${CGO_CFLAGS:-}"
		export CGO_LDFLAGS="'-L$OLM_PREFIX/lib' ${CGO_LDFLAGS:-}"
	elif $cross; then
		echo "Cross-compiling needs a libolm built for $target_arch." >&2
		echo "Run ./build-olm.sh $target_arch ${MACOSX_DEPLOYMENT_TARGET:-<macos-version>} and set OLM_PREFIX." >&2
		exit 1
	elif [[ -n ${MACOSX_DEPLOYMENT_TARGET:-} ]]; then
		echo "Warning: MACOSX_DEPLOYMENT_TARGET is set without OLM_PREFIX, so libolm is" >&2
		echo "linked from Homebrew, which is built for this Mac's macOS. The binary may not" >&2
		echo "start on older macOS. Run ./build-olm.sh and set OLM_PREFIX for a portable build." >&2
	fi
fi

# A portable build is meant to run on another Mac, so it must not pick up
# Homebrew dylibs built for this one.
portable=false
if $cross || [[ -n ${OLM_PREFIX:-} || -n ${MACOSX_DEPLOYMENT_TARGET:-} ]]; then
	portable=true
fi

# Homebrew paths for native builds on Apple Silicon. Not needed when libolm
# comes from OLM_PREFIX.
if ! $cross && [[ -z ${OLM_PREFIX:-} && $host_os == Darwin && $(uname -m) == arm64 && -z ${LIBRARY_PATH:-} && -d /opt/homebrew ]]; then
	echo "Using /opt/homebrew for LIBRARY_PATH and CPATH"
	export LIBRARY_PATH=/opt/homebrew/lib
	export CPATH=/opt/homebrew/include
	HEIF_PATH="$LIBRARY_PATH"
else
	HEIF_PATH="/usr/local/lib"
fi

# libheif is linked dynamically, so only enable it automatically for
# non-portable builds, where the library will be present at runtime.
if ! $portable && [[ -z ${NO_HEIF:-} && -f "$HEIF_PATH/libheif.1.dylib" ]]; then
	build_tags="libheif"
fi

go build -tags "$build_tags" -ldflags "-X main.Tag=$(git describe --exact-match --tags 2>/dev/null) -X main.Commit=$(git rev-parse HEAD) -X 'main.BuildTime=$(date '+%b %_d %Y, %H:%M:%S')'" "$@"
