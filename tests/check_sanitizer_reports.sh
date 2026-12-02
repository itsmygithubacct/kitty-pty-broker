#!/bin/sh
# Fail if the sanitizer run left any ASan or UBSan report in DIRECTORY.
#
# Each pattern is checked on its own: a single `ls` over both patterns exits
# non-zero when only one kind of report exists, which used to read as clean.
set -u

directory=$1
found=0
for report in "$directory"/asan.* "$directory"/ubsan.*; do
    [ -e "$report" ] || continue
    if [ "$found" -eq 0 ]; then
        echo "sanitizer reports were produced:" >&2
        found=1
    fi
    echo "--- $report" >&2
    cat "$report" >&2
done
[ "$found" -eq 0 ] || exit 1
echo "no sanitizer reports"
