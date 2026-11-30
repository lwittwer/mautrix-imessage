#!/bin/bash
set -euo pipefail

if [[ $(arch) == "arm64" && -d /opt/homebrew ]]; then
	if [[ -z "${LIBRARY_PATH:-}" ]]; then
		export LIBRARY_PATH=/opt/homebrew/lib
	fi
	if [[ -z "${CPATH:-}" ]]; then
		export CPATH=/opt/homebrew/include
	fi
fi

if [[ $# -eq 0 ]]; then
	exec go test ./...
fi

exec go test "$@"
