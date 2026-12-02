# kitty-pty-broker

`kitty-pty-broker` is a small C11/POSIX library and companion executable that
separates a terminal pane's lifetime from its graphical frontend without
placing a terminal multiplexer in the byte stream.

An independent broker process owns the real PTY and shell process group. A
frontend attaches over a private Unix socket through the included client; the
client forwards terminal bytes unchanged and propagates `SIGWINCH` dimensions.
If the frontend exits or crashes, only that attachment disappears. The PTY,
shell, and applications continue running and can be attached again.

Because the broker does not parse or wrap terminal output, live Kitty graphics
protocol commands—including local file and POSIX shared-memory transfers—retain
their native behavior. This differs from tmux-style persistence, which inserts
another terminal parser and requires graphics passthrough.

## Build and test

```sh
make
make test
make sanitize
make compatibility
make FUZZ_SECONDS=15 fuzz
make benchmark
```

`compatibility` exercises new-client/old-broker and old-client/new-broker
attachments. The fuzzer drives the framed receive path under ASan and UBSan.
The benchmark reports median live, transcript, graphics-elision, and replay
throughput; run `build/benchmark-broker BYTES SAMPLES` to choose its workload.
Replay throughput deliberately trades a fraction of its ceiling for liveness:
the replay is paced through the client's bounded queue rather than streamed in
one blocking burst, which is what keeps `status` and `kill` answering while a
reattach drains tens of megabytes of history.

The build produces:

- `libkitty-pty-broker.so` and `libkitty-pty-broker.a`
- `kitty-pty-broker`, a CLI built on the public library

The only non-libc dependency is the platform PTY utility library (`libutil` on
Linux).

## CLI

```sh
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" run --id work -- bash
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" \
    run --id work --transcript ~/.local/state/work.log -- bash
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" attach work
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" attach work --resume 0:4096
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" observe work
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" observe work --from 0:4096
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" list --json
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" status work --json
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" kill work
kitty-pty-broker --runtime-dir "$XDG_RUNTIME_DIR/kpb" tui
```

`run` starts the broker and attaches the current terminal. Disconnecting that
client leaves the session alive. `kill` is the deliberate termination path;
the broker first sends `SIGTERM` to every process group in the pane's terminal
session, then `SIGKILL` after a bounded grace period. That pass reaches every
remaining member of the session, even when the session leader exits first, so a
job that ignores `SIGTERM` does not outlive a killed pane.

`tui` opens the interactive session manager. Detached sessions are sorted
first; use the arrow keys or `j`/`k` to select one, Enter to attach, `x` to
request termination (with confirmation), `r` to refresh, and `q` to quit. The
interface uses only ANSI terminal controls and adds no runtime dependency.

`status`, `list` and the TUI probe each session with a bounded exchange
(connect, request and reply within two seconds), so a broker that is stopped or
stuck in I/O is reported as not answering — or left out of a listing — instead
of holding up every other session.

`observe` attaches read-only. It renders the pane but forwards nothing: keys
are consumed locally and `Ctrl-]` leaves. `SIGWINCH` is ignored, so watching a
pane cannot resize it. Any number of observers may watch a pane that is already
attached, or one that is not attached at all.

`observe`, and `attach` with `--resume`, print `cursor=EPOCH:OFFSET` to stderr
on exit. Pass that back as `--resume` or `--from` to continue where you stopped
instead of repainting from the start of the journal. Plain `attach ID` and
`run` keep the version 1 path, which works against brokers from any build but
tracks no cursor and prints none. To get a cursor from a first read-write
attach, start it as `attach ID --resume 0:0`: a cursor that matches nothing is
simply a full replay, and the version 2 attach then reports where it ended.

## Protocol version 2

Version 2 adds observers and resumable replay. It is negotiated per connection
and is invisible to anything that does not ask for it.

**The frame-format version stays at 1 and must never be bumped.** Both peers
reject any other value on every frame, so raising it would break every deployed
peer in both directions at once — including a plain `status` query. That is not
hypothetical here: a broker outlives its frontend by design, and an update
replaces the client binary while brokers from the previous build keep running.

The session version is negotiated inside the attach payload instead, and is
discriminated structurally rather than by a version field:

| Request | Payload | Meaning |
|---|---|---|
| `ATTACH` | 8 bytes | version 1 attach, exactly as before |
| `ATTACH` | 32 bytes | version 2 attach |
| `OBSERVE` | 32 bytes | version 2 read-only attach |

The broker emits an `ATTACH_REPLY` **if and only if** the request was 32 bytes,
so a version 1 peer can never receive a frame type it does not parse. A broker
that predates version 2 answers a 32-byte request with its existing
`invalid request` error, which a version 2 client reports as a protocol error
rather than silently degrading. `attach ID` with no flags still emits an 8-byte
request, so the shipped path works against any broker.

The reply carries the selected version, the journal epoch, the stream offset of
the first byte that follows, and flags for resumed, complete, and truncated. A
client adopts that offset as a cursor and advances it by the size of every
output payload it then receives.

### Resume

Within one epoch the journal is strictly append-only, so a resume offset only
becomes invalid when the epoch rolls over — which is exactly what eviction is
here. A request is honoured when the epoch matches and the offset is within the
journal; anything else silently becomes a full replay, reported by the absence
of the resumed flag. Resume never widens what a peer can see: it can only ask
for less than a full replay.

Each broker starts its journal in a fresh random epoch, so a cursor kept from an
earlier session under the same ID never matches its replacement and falls back
to a full replay instead of skipping the new session's first bytes.

The CLI advances its printed cursor only by bytes actually written to stdout,
so a consumer that resumes after a failed write is sent the undelivered bytes
again.

### Cursor updates (version 3)

Version 3 is version 2 plus one frame. When the journal rolls over while a
version 3 peer is attached, the broker sends `CURSOR` (16 bytes: epoch and
offset) right after the output that caused it, and when a pending replay
restarts in a new epoch. The peer replaces its cursor with that value
(`KPB_EVENT_CURSOR` in the library), so a connection that saw every byte can
resume with nothing to repaint. The negotiated version is the lower of the two
peers' maxima, so a version 2 peer never receives the frame; its cursor stays in
the old epoch, and resuming from it falls back to a full replay.

### Observers

- Read-only, enforced by the broker rather than by the client's restraint. Any
  frame an observer sends ends its connection: `DETACH` closes silently,
  `INPUT` and `RESIZE` are refused with an error first. Only the frame header
  is ever read, so an observer cannot make the broker read an attacker-chosen
  payload size.
- Capped at `KPB_OBSERVER_MAX` (8). The next request is refused with
  `KPB_ERR_BUSY` and disturbs neither the accepted set nor the pane.
- **Non-blocking, with a bounded queue.** The read-write client is written
  through a bounded queue too: past a high-water mark the broker stops reading
  the PTY, the kernel's buffer fills, and the shell blocks in `write()` — so a
  frontend that stops reading still stops the shell, but can no longer stop
  the broker, and `status` and `kill` keep working throughout. An observer
  must not have even that much power over the pane, so one that falls behind
  is disconnected rather than buffered. Resume is what makes that cheap — a
  dropped observer reattaches and asks for the bytes it missed.
- Replay on attach is bounded to the newest `KPB_OBSERVER_REPLAY_MAX` (1 MiB),
  prefixed with a terminal reset and flagged as truncated. That bound is kept
  strictly below the queue limit so a fresh replay can never by itself trip the
  drop policy.
- An observer never reaches the PTY: not `apply_size` at admission, not
  `queue_input` afterwards.
- `attached` in the status reply still means the read-write slot is taken.
  Observers deliberately do not set it, because callers filter reusable panes on
  that flag. Observer count is not exposed.

## Library contract

The public API is in `include/kitty_pty_broker.h`. It supports:

- cryptographically random or caller-supplied stable session IDs;
- spawning a command under an independently owned PTY;
- attach, input, resize, output, detach, status, list, and terminate operations;
- read-only observation and resumable replay through `kpb_observe` and
  `kpb_attach_with_options`; the original `kpb_attach` is unchanged and remains
  the version 1 entry point;
- bounded input queuing so large pastes respect PTY backpressure without loss;
- batched PTY output and vectored frame writes, bounded by `KPB_IO_CHUNK`;
- versioned framed communication over owner-only Unix sockets;
- a bounded replay journal for reconstructing a newly attached terminal;
- an optional durable transcript of session output.

`kpb_spawn` preserves caller descriptors for the command subject to normal
`FD_CLOEXEC` handling, as a direct spawn would, but the persistent broker
closes its own copies after the PTY child is created. The command starts with
an empty signal mask, and dispositions the broker changes for its own lifecycle
are restored to their conventional defaults. The persistent broker is not a
child of the caller: `kpb_spawn` detaches it through an intermediate process
that it reaps before returning, so an embedding application never collects a
zombie per finished session. The reported broker PID is for `kill` and
inspection only; callers must not `waitpid` on it. `kpb_spawn_attached`
returns the session already attached read-write, connected before the command
starts, so a command that exits immediately still delivers its output and exit
status; `run` uses it. The broker keeps its own descriptors clear of 0-2, so a
caller running with its standard descriptors closed still gets the true launch
result.

Runtime and session directories must be absolute, real directories owned by
the current user. They are forced to mode `0700`; sockets and metadata are
private. Session IDs are conservative single path components. On Linux the
broker validates each connecting peer and the client validates the broker with
`SO_PEERCRED`, so neither side accepts a socket owned by another user.

## Replay and graphics

Live bytes are always transparent. The broker also journals output so a fresh
frontend can reconstruct terminal state. The default journal limit is 64 MiB.
When the limit is reached, the broker starts a new replay epoch with a terminal
reset and marks the status as incomplete; this bounds storage without
pretending an arbitrarily long raw terminal stream is a serializable snapshot.
A journal write error (a full runtime filesystem, an exhausted quota) never
stops the pane: the broker gives up replay for that session, empties the
journal, starts a new epoch, ends any replay in progress, and keeps delivering
live output and writing the transcript. Status keeps the error
(`kpb_status.journal_error`, `"journal_error"` in JSON) and reports history as
incomplete.

## Transcripts

`--transcript PATH` additionally records session output to a durable log. This
is a different guarantee from the replay journal, and the two are deliberately
not shared: the journal exists to repaint one reattaching client and therefore
discards all history when it overflows, while a transcript keeps the newest
bytes and never emits a terminal reset.

- `--transcript-limit BYTES` bounds the file (default 8 MiB). On overflow the
  newest three quarters of the budget are slid to the front of the same inode
  and the rest is dropped, so a single long-lived writer keeps its descriptor.
- `--transcript-graphics elide|keep` selects payload handling. The default
  `elide` replaces the body of kitty graphics APC sequences (`ESC _ G … ESC \`)
  with a short byte-count marker, because one pane running a pixel desktop, a
  browser, or `icat` can emit megabytes per second and would otherwise evict
  every readable line within seconds. `keep` records the stream verbatim.
- The transcript is written by the broker itself, so an unattached or detached
  pane is still captured. Only PTY *output* is recorded; input reaches the file
  solely through terminal echo, so a password prompt that suppresses echo is
  not captured.
- The file is created `0600` and opened `O_NOFOLLOW`. An existing transcript is
  forced back to `0600`, brought within the configured limit immediately, and
  then continued rather than replaced, so a recovered pane keeps its bounded
  history. Transcript failures are non-fatal: the broker closes the log and
  the pane keeps running. They are not silent either: `run` warns once when the
  transcript cannot be opened, and `status`/`list` report a transcript stopped
  by a later write error (`kpb_status.transcript_state` and
  `transcript_error`; `"transcript"` and `"transcript_error"` in JSON).
- One live session writes a given transcript. The broker holds an exclusive
  lock on the file while it is open, so a second session pointed at the same
  file is refused it (reported as in use by another session) instead of
  overwriting the first one's output. The lock ends with the session, so a
  later session can continue the file.

Elision makes a default transcript a faithful record of *text*, not a byte-exact
capture of the stream. Use `keep` when the graphics bytes themselves are the
subject of the investigation.

Local file or shared-memory graphics resources can be consumed and removed by
the first frontend, so their historical escape sequences are not independently
replayable. Long-running graphical applications receive a resize after attach
and can redraw. Hosts that require exact static-image restoration should use
direct (`t=d`) Kitty graphics transmission or provide terminal-state
checkpoints through a future protocol extension.

## Scope

This library protects panes from frontend loss. It cannot survive the broker
itself being sent `SIGKILL`, the OOM killer, a reboot, or loss of the user
session. Threads are deliberately not used as a lifetime boundary because all
threads die with their process.

A session lost that way does not leave permanent garbage, though: the session
directory's metadata records the broker's pid, and a later `list` or a respawn
under the same ID removes the directory once that process is provably gone.
Anything short of proof — unreadable metadata or a pid that still exists —
leaves the directory untouched, so a live session is never reaped. A directory
without metadata is a reservation: the spawning call locks it before anyone can
see it and the broker holds that lock for its whole life, so one whose lock is
free was abandoned mid-startup and is reclaimed rather than blocking its ID. Proof, removal, and
recreation are serialised through a lock on the sessions directory, so two
concurrent respawns of the same ID cannot reap each other's fresh session.
Reaping happens only inside runtime, sessions and session directories that are
real directories owned by the current user and writable by nobody else; every
read and removal is relative to those verified descriptors and refuses symbolic
links, so a tree someone else controls is listed but never cleaned.

## License

MIT
