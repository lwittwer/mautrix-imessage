#!/bin/bash
set -euo pipefail

# With -race, every test binary sleeps 1s before exiting so that late races can
# still be reported. 100ms is plenty for local runs; CI keeps the default.
# Options already in GORACE take precedence.
export GORACE="atexit_sleep_ms=100 ${GORACE:-}"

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
