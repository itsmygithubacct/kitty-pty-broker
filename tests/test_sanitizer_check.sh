#!/bin/sh
# The sanitizer report check must fail on either kind of report alone.
set -u

here=$(dirname "$0")
work=$(mktemp -d /tmp/kpb-sanitizer-check.XXXXXX)
trap 'rm -rf "$work"' EXIT

expect() {
    wanted=$1
    sh "$here/check_sanitizer_reports.sh" "$work" >/dev/null 2>&1
    status=$?
    if [ "$wanted" = clean ] && [ "$status" -ne 0 ]; then
        echo "sanitizer check failed on a clean directory" >&2
        exit 1
    fi
    if [ "$wanted" = dirty ] && [ "$status" -eq 0 ]; then
        echo "sanitizer check missed: $(ls "$work")" >&2
        exit 1
    fi
}

expect clean
: >"$work/asan.123"
expect dirty
rm -f "$work/asan.123"
: >"$work/ubsan.456"
expect dirty
: >"$work/asan.789"
expect dirty
printf 'kitty-pty-broker sanitizer check tests passed\n'
