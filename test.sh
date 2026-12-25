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
	set -- ./...
fi

# Go only stops a deadlocked test after 10 minutes. A normal run takes a few
# seconds per package, so fail after 1 minute, with goroutine stacks. Repeated
# runs, benchmarks and fuzzing keep Go's default, and an explicit -timeout wins.
timeout=1m
for arg in "$@"; do
	case $arg in
		-count=1 | --count=1) ;;
		-count* | --count* | -cpu | -cpu=* | --cpu | --cpu=* | -bench* | --bench* | -fuzz* | --fuzz*) timeout=10m ;;
	esac
done

exec go test -timeout "$timeout" "$@"
