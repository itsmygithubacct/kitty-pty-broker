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

printf 'kitty-pty-broker CLI runtime tests passed\n'
