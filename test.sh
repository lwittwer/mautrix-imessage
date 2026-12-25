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
	set -- ./...
fi

# Go only stops a deadlocked test after 10 minutes. A normal run takes a few
# seconds per package, so fail after 1 minute, with goroutine stacks. Repeated
# runs, benchmarks and fuzzing keep Go's default, and an explicit -timeout wins.
timeout=1m
expect_count=0
for arg in "$@"; do
	if [[ $expect_count -eq 1 ]]; then
		expect_count=0
		if [[ $arg != 1 ]]; then
			timeout=10m
		fi
		continue
	fi
	case $arg in
		-count | --count) expect_count=1 ;;
		-count=1 | --count=1) ;;
		-count=* | --count=* | -cpu | -cpu=* | --cpu | --cpu=* | -bench* | --bench* | -fuzz* | --fuzz*) timeout=10m ;;
	esac
done

exec go test -timeout "$timeout" "$@"
