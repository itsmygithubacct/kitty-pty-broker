#!/usr/bin/env bash
#
# Protocol compatibility across a build boundary.
#
# A broker process outlives its frontend by design, and this project is built
# to one fixed path with no generations, so an update replaces the client
# binary while brokers from the previous build keep running.  Mixed versions
# are therefore the normal case during an update, not an edge case, and both
# directions have to work.
#
# This test is deliberately not part of `make test`: it builds a second
# revision from git, which the ordinary suite must not require.
#
#   tests/mixed_version.sh [BASE_REVISION]
#
# BASE_REVISION is the last revision that predates the protocol-2 work, and it
# is a fixed commit rather than something derived from a branch.
#
# It used to default to `merge-base HEAD main`, which was right exactly while
# this work sat on a feature branch and silently wrong the moment it was merged:
# from then on the "old" side resolved to the same commit as the new one, both
# binaries reported protocol-max=2, and the check that an old broker REFUSES an
# observe failed - correctly, because the thing being called old was not old.
# A compatibility test whose notion of "old" moves with the branch stops being a
# compatibility test on the day it matters.
set -u

root=$(cd -- "$(dirname -- "$0")/.." && pwd)
KPB_PRE_V2=12ac22a3c95b34c70d4c05b650411b44b738e066
base=${1:-$KPB_PRE_V2}
work=$(mktemp -d /tmp/kpbmv.XXXXXX)
old_tree="$work/old"
new_build="$work/new-build"
old_build="$work/old-build"
failures=0

# Called indirectly by the EXIT trap; ShellCheck 0.9 does not follow that edge.
# shellcheck disable=SC2317
cleanup() {
    for runtime in "$work"/rt-*; do
        [ -d "$runtime" ] || continue
        for binary in "$new_build/kitty-pty-broker" "$old_build/kitty-pty-broker"; do
            [ -x "$binary" ] || continue
            "$binary" --runtime-dir "$runtime" list 2>/dev/null \
                | awk '{print $1}' \
                | while read -r id; do
                    [ -n "$id" ] && "$binary" --runtime-dir "$runtime" kill "$id" >/dev/null 2>&1
                done
        done
    done
    sleep 0.5
    git -C "$root" worktree remove --force "$old_tree" >/dev/null 2>&1
    rm -rf -- "$work"
}
trap cleanup EXIT

report() {
    if [ "$1" = pass ]; then
        printf 'pass  %s\n' "$2"
    else
        printf 'FAIL  %s\n' "$2"
        failures=$((failures + 1))
    fi
}

echo "base revision: $base"
git -C "$root" worktree add --detach "$old_tree" "$base" >/dev/null 2>&1 || {
    echo "could not create a worktree at $base" >&2
    exit 2
}
"${MAKE:-make}" -C "$root" BUILD_DIR="$new_build" --silent >/dev/null || {
    echo "current build failed" >&2; exit 2;
}
"${MAKE:-make}" -C "$old_tree" BUILD_DIR="$old_build" --silent >/dev/null || {
    echo "base build failed" >&2; exit 2;
}

new_cli="$new_build/kitty-pty-broker"
old_cli="$old_build/kitty-pty-broker"
echo "new: $("$new_cli" version)"
echo "old: $("$old_cli" version)"

# Start a pane under $1 and leave it running with nothing attached.
#
# `run` both starts the session and attaches to it, so its stdin is /dev/null:
# the attach ends immediately at EOF and the pane keeps running with its
# read-write slot free, which is what the attaches below need.
start_session() {
    local binary=$1 runtime=$2 id=$3
    setsid "$binary" --runtime-dir "$runtime" run --id "$id" \
        -- /bin/sh -c 'stty -echo; printf "MIXED_OK:"; sleep 20' \
        </dev/null >/dev/null 2>&1 &
    local attempt=0
    while [ "$attempt" -lt 40 ]; do
        attempt=$((attempt + 1))
        if "$binary" --runtime-dir "$runtime" status "$id" 2>/dev/null | grep -q detached; then
            return 0
        fi
        sleep 0.25
    done
    return 1
}

# --- new client against an old broker: the update-time case ----------------
rt_old=$work/rt-old
mkdir -p "$rt_old"; chmod 700 "$rt_old"
if start_session "$old_cli" "$rt_old" pane; then
    out=$(timeout 5 "$new_cli" --runtime-dir "$rt_old" attach pane </dev/null 2>/dev/null || true)
    case "$out" in
        *MIXED_OK:*) report pass "new client attaches an old broker" ;;
        *)           report fail "new client attaches an old broker (got: $out)" ;;
    esac

    # A capability the old broker does not have must fail promptly and
    # legibly, never hang and never appear to succeed.
    err=$(timeout 5 "$new_cli" --runtime-dir "$rt_old" observe pane </dev/null 2>&1 >/dev/null)
    status=$?
    if [ "$status" -eq 124 ]; then
        report fail "new client observe against an old broker hung"
    elif [ "$status" -eq 0 ]; then
        report fail "new client observe against an old broker reported success"
    else
        case "$err" in
            *"protocol error"*) report pass "new client observe against an old broker is refused clearly" ;;
            *)                  report fail "new client observe against an old broker: unclear error ($err)" ;;
        esac
    fi

    # Identity-bound kill against a broker that predates it.  The old broker
    # answers the 8-byte TERMINATE payload with its existing "invalid request"
    # error and does nothing; the client must report that as "cannot verify"
    # (exit 5) and must NOT fall back to an unconditional kill.
    started=$("$new_cli" --runtime-dir "$rt_old" status pane --json | sed -n 's/.*"started_millis":\([0-9]*\).*/\1/p')
    if command -v python3 >/dev/null 2>&1; then
        raw=$(python3 - "$rt_old/sessions/pane/control.sock" <<'PY2'
import socket, struct, sys
s = socket.socket(socket.AF_UNIX); s.connect(sys.argv[1])
s.sendall(struct.pack(">IHHI", 0x4b504231, 1, 6, 8) + struct.pack(">Q", 1))
h = s.recv(12); n = struct.unpack(">I", h[8:12])[0]
print("type=%d text=%s" % (struct.unpack(">H", h[6:8])[0], s.recv(n).decode()))
PY2
)
        printf 'old broker answers an 8-byte TERMINATE with: %s\n' "$raw"
        case "$raw" in
            "type=10 text=invalid request") report pass "old broker answers the new payload with invalid request" ;;
            *)                              report fail "old broker answer was: $raw" ;;
        esac
    fi
    err=$(timeout 5 "$new_cli" --runtime-dir "$rt_old" kill pane --expect-started "$started" 2>&1 >/dev/null)
    status=$?
    sleep 0.5
    if [ "$status" -eq 5 ] && "$new_cli" --runtime-dir "$rt_old" status pane >/dev/null 2>&1; then
        report pass "new client: identity-bound kill of an old broker is unsupported (exit 5) and the session survives"
    else
        report fail "new client: identity-bound kill of an old broker (exit $status: $err)"
    fi
    timeout 5 "$new_cli" --runtime-dir "$rt_old" kill pane >/dev/null 2>&1
    sleep 0.5
    if ! "$new_cli" --runtime-dir "$rt_old" status pane >/dev/null 2>&1; then
        report pass "new client: plain kill still ends an old broker's session"
    else
        report fail "new client: plain kill did not end an old broker's session"
    fi
else
    report fail "could not start a session under the old broker"
fi

# --- old client against a new broker ---------------------------------------
rt_new=$work/rt-new
mkdir -p "$rt_new"; chmod 700 "$rt_new"
if start_session "$new_cli" "$rt_new" pane; then
    out=$(timeout 5 "$old_cli" --runtime-dir "$rt_new" attach pane </dev/null 2>/dev/null || true)
    case "$out" in
        *MIXED_OK:*) report pass "old client attaches a new broker" ;;
        *)           report fail "old client attaches a new broker (got: $out)" ;;
    esac

    # And it keeps working while observers are watching the same pane.
    timeout 4 "$new_cli" --runtime-dir "$rt_new" observe pane </dev/null >/dev/null 2>&1 &
    watcher=$!
    sleep 1
    out=$(timeout 5 "$old_cli" --runtime-dir "$rt_new" attach pane </dev/null 2>/dev/null || true)
    wait "$watcher" 2>/dev/null || true
    case "$out" in
        *MIXED_OK:*) report pass "old client is undisturbed by an observer" ;;
        *)           report fail "old client is undisturbed by an observer (got: $out)" ;;
    esac

    # And the unchanged empty-payload kill from an old client still works.
    timeout 5 "$old_cli" --runtime-dir "$rt_new" kill pane >/dev/null 2>&1
    sleep 0.5
    if ! "$new_cli" --runtime-dir "$rt_new" status pane >/dev/null 2>&1; then
        report pass "old client's kill ends a new broker's session"
    else
        report fail "old client's kill did not end a new broker's session"
    fi
else
    report fail "could not start a session under the new broker"
fi

if [ "$failures" -eq 0 ]; then
    echo "all mixed-version checks passed"
    exit 0
fi
echo "$failures mixed-version check(s) failed" >&2
exit 1
