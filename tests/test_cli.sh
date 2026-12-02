#!/bin/sh
set -u

cli=$1
runtime=/tmp/kitty-pty-broker-cli-parser-not-created

expect_usage() {
    "$@" >/dev/null 2>&1
    status=$?
    if [ "$status" -ne 2 ]; then
        printf 'expected usage exit 2, got %s: ' "$status" >&2
        printf '%s ' "$@" >&2
        printf '\n' >&2
        exit 1
    fi
}

for value in '' -1 +1 ' 1' 1x 18446744073709551615; do
    expect_usage "$cli" --runtime-dir "$runtime" run --journal-limit "$value" -- /bin/true
    expect_usage "$cli" --runtime-dir "$runtime" run --transcript-limit "$value" -- /bin/true
done

for cursor in -1:0 +1:0 ' 1:0' 1:-1 1:+1 1: 1:0x :1; do
    expect_usage "$cli" --runtime-dir "$runtime" attach pane --resume "$cursor"
    expect_usage "$cli" --runtime-dir "$runtime" observe pane --from "$cursor"
done

printf 'kitty-pty-broker CLI parser tests passed\n'

# Default runtime: `run` must leave the caller's working directory alone and
# put the session in the derived runtime directory, repairing an owned
# runtime directory whose mode is not 0700 even when it is owner-only.
cli=$(realpath "$cli")
work=$(mktemp -d /tmp/kpb-runtime.XXXXXX)
trap 'rm -rf "$work"' EXIT
mkdir "$work/project" "$work/kitty-pty-broker"
chmod 755 "$work/project"
chmod 500 "$work/kitty-pty-broker"
(
    cd "$work/project" || exit 1
    unset KITTY_PTY_BROKER_RUNTIME
    export XDG_RUNTIME_DIR="$work"
    if ! "$cli" run --id path -- sleep 2 </dev/null >/dev/null 2>&1; then
        echo "default run failed" >&2
        exit 1
    fi
    if [ "$(stat -c %a .)" != 755 ]; then
        echo "run changed the working directory mode to $(stat -c %a .)" >&2
        exit 1
    fi
    if [ -e sessions ]; then
        echo "run put sessions in the working directory" >&2
        exit 1
    fi
    if [ "$(stat -c %a "$work/kitty-pty-broker")" != 700 ]; then
        echo "runtime directory mode was not repaired" >&2
        exit 1
    fi
    if ! "$cli" status path >/dev/null 2>&1; then
        echo "default status cannot find the session it started" >&2
        exit 1
    fi
    attempt=0
    while "$cli" status path >/dev/null 2>&1; do
        attempt=$((attempt + 1))
        if [ "$attempt" -gt 100 ]; then
            "$cli" kill path >/dev/null 2>&1
            echo "session did not end" >&2
            exit 1
        fi
        sleep 0.1
    done
) || exit 1

# A transcript that cannot be opened is reported once by run, and the pane
# still starts.
warnings=$("$cli" --runtime-dir "$work/rt" run --id nolog --transcript "$work/missing/log" \
    -- true </dev/null 2>&1 >/dev/null)
case $warnings in
    *"transcript $work/missing/log: No such file or directory"*) ;;
    *)
        printf 'run did not report the transcript failure: %s\n' "$warnings" >&2
        exit 1
        ;;
esac

# Command summaries: controls must not reach the terminal raw, and JSON must
# stay valid UTF-8 even when the stored command ends mid-character.  The
# argument is sized so the 511-byte command field cuts an e-acute in half.
esc=$(printf '\033')
acute=$(printf '\303\251')
arg="${esc}[2J$(printf '\n\t')AB"
count=0
while [ "$count" -lt 300 ]; do
    arg="$arg$acute"
    count=$((count + 1))
done
"$cli" --runtime-dir "$work/rt" run --id ctl -- sh -c 'sleep 5' x "$arg" </dev/null >/dev/null 2>&1
"$cli" --runtime-dir "$work/rt" status ctl --json >"$work/status.json"
"$cli" --runtime-dir "$work/rt" status ctl >"$work/status.txt"
"$cli" --runtime-dir "$work/rt" list >"$work/list.txt"
"$cli" --runtime-dir "$work/rt" kill ctl >/dev/null 2>&1
if ! iconv -f UTF-8 -t UTF-8 "$work/status.json" >/dev/null 2>&1; then
    echo "status --json is not valid UTF-8" >&2
    exit 1
fi
if ! grep -q 'x \\u001b\[2J\\n\\tAB' "$work/status.json"; then
    echo "status --json lost the escaped command" >&2
    exit 1
fi
if command -v python3 >/dev/null 2>&1 &&
    ! python3 -c 'import json, sys; json.load(open(sys.argv[1], encoding="utf-8"))' \
        "$work/status.json"; then
    echo "status --json does not parse" >&2
    exit 1
fi
for output in "$work/status.txt" "$work/list.txt"; do
    if grep -q "$esc" "$output" || [ "$(wc -l <"$output")" -ne 1 ]; then
        echo "human output carries raw controls: $output" >&2
        exit 1
    fi
    if ! grep -q 'x \\x1b\[2J\\n\\tAB' "$output"; then
        echo "human output does not show the escaped command: $output" >&2
        exit 1
    fi
done

# A failed stdout write must not advance the printed resume cursor past the
# bytes that were never delivered.
"$cli" --runtime-dir "$work/rt" run --id full -- sh -c 'printf HELLO; exec sleep 5' \
    </dev/null >/dev/null 2>&1
attempt=0
until "$cli" --runtime-dir "$work/rt" status full --json | grep -q '"journal_bytes":5,'; do
    attempt=$((attempt + 1))
    if [ "$attempt" -gt 100 ]; then
        echo "session never printed HELLO" >&2
        exit 1
    fi
    sleep 0.05
done
epoch=$("$cli" --runtime-dir "$work/rt" status full --json |
    sed -n 's/.*"journal_epoch":\([0-9]*\).*/\1/p')
"$cli" --runtime-dir "$work/rt" observe full </dev/null >/dev/full 2>"$work/full.err"
if ! grep -q "cursor=$epoch:0\$" "$work/full.err"; then
    printf 'cursor advanced past a failed write: %s\n' "$(cat "$work/full.err")" >&2
    exit 1
fi
resumed=$("$cli" --runtime-dir "$work/rt" observe full --from "$epoch:0" </dev/null 2>/dev/null)
"$cli" --runtime-dir "$work/rt" kill full >/dev/null 2>&1
if [ "$resumed" != HELLO ]; then
    printf 'resuming from the printed cursor lost output: %s\n' "$resumed" >&2
    exit 1
fi

# An input pipe whose writer has gone is end of input: attach must leave, not
# spin on the hangup until the pane exits.
"$cli" --runtime-dir "$work/rt" run --id hup -- sleep 6 </dev/null >/dev/null 2>&1
started=$(date +%s)
: | "$cli" --runtime-dir "$work/rt" attach hup >/dev/null 2>&1
elapsed=$(($(date +%s) - started))
"$cli" --runtime-dir "$work/rt" kill hup >/dev/null 2>&1
if [ "$elapsed" -ge 4 ]; then
    printf 'attach waited %ss on a hung-up stdin\n' "$elapsed" >&2
    exit 1
fi

# A command that cannot start exits at once; run must report its status
# (127) every time, not lose the race with the broker's cleanup.  Standard
# input is held open with no data, as an interactive terminal would be.
mkfifo "$work/stdin"
exec 3<>"$work/stdin"
round=0
while [ "$round" -lt 12 ]; do
    "$cli" --runtime-dir "$work/rt" run --id fast -- /nonexistent/kpb-command \
        <&3 >/dev/null 2>&1
    status=$?
    if [ "$status" -ne 127 ]; then
        printf 'run of a missing command exited %s on round %s\n' "$status" "$round" >&2
        exit 1
    fi
    attempt=0
    while "$cli" --runtime-dir "$work/rt" status fast >/dev/null 2>&1; do
        attempt=$((attempt + 1))
        [ "$attempt" -gt 100 ] && break
        sleep 0.05
    done
    round=$((round + 1))
done
exec 3<&-

# The README's cursor contract: plain attach (version 1) prints no cursor,
# and `attach ID --resume 0:0` is the documented way to get one.
"$cli" --runtime-dir "$work/rt" run --id cursor -- sh -c 'printf HI; exec sleep 5' \
    </dev/null >/dev/null 2>&1
"$cli" --runtime-dir "$work/rt" attach cursor </dev/null >/dev/null 2>"$work/plain.err"
"$cli" --runtime-dir "$work/rt" attach cursor --resume 0:0 \
    </dev/null >/dev/null 2>"$work/resume.err"
"$cli" --runtime-dir "$work/rt" kill cursor >/dev/null 2>&1
if grep -q 'cursor=' "$work/plain.err"; then
    echo "plain attach printed a cursor the README says it does not" >&2
    exit 1
fi
if ! grep -q 'cursor=[0-9]*:[0-9]*$' "$work/resume.err"; then
    echo "attach --resume 0:0 printed no cursor" >&2
    exit 1
fi

printf 'kitty-pty-broker CLI runtime tests passed\n'
