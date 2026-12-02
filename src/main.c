#define _GNU_SOURCE

#include "kitty_pty_broker.h"
#include "internal.h"
#include "tui.h"

#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/wait.h>
#include <termios.h>
#include <unistd.h>

static volatile sig_atomic_t resize_pending;
static volatile sig_atomic_t stop_pending;

static void
handle_resize(int signal_number) {
    (void)signal_number;
    resize_pending = 1;
}

static void
handle_stop(int signal_number) {
    (void)signal_number;
    stop_pending = 1;
}

static const char *
default_runtime(char output[KPB_PATH_MAX]) {
    const char *configured = getenv("KITTY_PTY_BROKER_RUNTIME");
    const char *xdg = getenv("XDG_RUNTIME_DIR");
    int count;
    if (configured && configured[0] == '/') return configured;
    if (xdg && xdg[0] == '/') {
        count = snprintf(output, KPB_PATH_MAX, "%s/kitty-pty-broker", xdg);
    } else {
        count = snprintf(output, KPB_PATH_MAX, "/tmp/kitty-pty-broker-%lu", (unsigned long)geteuid());
    }
    return count < 0 || count >= KPB_PATH_MAX ? NULL : output;
}

static void
get_size(struct winsize *size) {
    memset(size, 0, sizeof *size);
    if (ioctl(STDIN_FILENO, TIOCGWINSZ, size) != 0) {
        size->ws_row = 24;
        size->ws_col = 80;
    }
}

static int
parse_u64_prefix(const char *text, uint64_t *value, const char **end_out) {
    char *end = NULL;
    unsigned long long parsed;
    if (!text || text[0] < '0' || text[0] > '9') return -1;
    errno = 0;
    parsed = strtoull(text, &end, 10);
    if (errno || !end || end == text || parsed > UINT64_MAX) return -1;
    *value = (uint64_t)parsed;
    *end_out = end;
    return 0;
}

static int
parse_storage_limit(const char *text, uint64_t *value) {
    const char *end;
    return parse_u64_prefix(text, value, &end) == 0 && *end == '\0' &&
        *value <= INT64_MAX ? 0 : -1;
}

/* write_all_fd that reports how much it wrote before failing. */
static int
write_counted(int fd, const void *data, size_t size, size_t *written) {
    const unsigned char *cursor = data;
    *written = 0;
    while (*written < size) {
        ssize_t count = write(fd, cursor + *written, size - *written);
        if (count < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (count == 0) return -1;
        *written += (size_t)count;
    }
    return 0;
}

/* `options` NULL keeps the plain version-1 attach that every existing caller
 * uses, which is also what makes this safe against a broker left running by a
 * previous build. */
static int
bridge(
    const char *runtime_dir,
    const char *session_id,
    const kpb_attach_options *options,
    kpb_connection *preattached
) {
    unsigned char buffer[KPB_IO_CHUNK];
    struct termios saved;
    struct termios raw;
    struct sigaction action;
    struct winsize size;
    sigset_t blocked;
    sigset_t original;
    kpb_connection connection;
    kpb_attach_result attached;
    bool observing = options && options->mode == KPB_ATTACH_OBSERVE;
    bool have_termios = false;
    bool replay_done = false;
    bool track_cursor = false;
    uint64_t cursor_epoch = 0;
    uint64_t cursor_offset = 0;
    int exit_code = 0;
    kpb_result result;

    get_size(&size);
    memset(&attached, 0, sizeof attached);
    if (preattached) {
        connection = *preattached;
        result = KPB_OK;
    } else if (options) {
        kpb_attach_options request = *options;
        if (!observing) {
            request.rows = size.ws_row;
            request.columns = size.ws_col;
            request.xpixel = size.ws_xpixel;
            request.ypixel = size.ws_ypixel;
        }
        result = kpb_attach_with_options(
            runtime_dir, session_id, &request, &connection, &attached);
        if (result == KPB_OK && attached.version >= 2) {
            track_cursor = true;
            cursor_epoch = attached.journal_epoch;
            cursor_offset = attached.journal_offset;
        }
    } else {
        result = kpb_attach(
            runtime_dir, session_id,
            size.ws_row, size.ws_col, size.ws_xpixel, size.ws_ypixel,
            &connection
        );
    }
    if (result != KPB_OK) {
        fprintf(stderr, "kitty-pty-broker: attach %s: %s", session_id, kpb_result_string(result));
        if (result == KPB_ERR_SYSTEM) fprintf(stderr, ": %s", strerror(errno));
        fputc('\n', stderr);
        return 1;
    }

    if (isatty(STDIN_FILENO) && tcgetattr(STDIN_FILENO, &saved) == 0) {
        raw = saved;
        cfmakeraw(&raw);
        if (tcsetattr(STDIN_FILENO, TCSANOW, &raw) == 0) have_termios = true;
    }

    memset(&action, 0, sizeof action);
    sigemptyset(&action.sa_mask);
    action.sa_handler = handle_resize;
    sigaction(SIGWINCH, &action, NULL);
    action.sa_handler = handle_stop;
    sigaction(SIGHUP, &action, NULL);
    sigaction(SIGTERM, &action, NULL);
    sigaction(SIGINT, &action, NULL);
    signal(SIGPIPE, SIG_IGN);

    /* The pending flags are checked at the top of the loop, and the wait
     * below has to wake when one is set.  Handlers alone are not enough: a
     * signal landing between the check and the wait would be absorbed with
     * the wait still ahead, so the signals are blocked here and atomically
     * unblocked only inside ppoll - the same construction the broker uses
     * for SIGCHLD, rather than a fallback timeout that would wake every
     * attached client ten times a second for the life of the pane. */
    sigemptyset(&blocked);
    sigaddset(&blocked, SIGWINCH);
    sigaddset(&blocked, SIGHUP);
    sigaddset(&blocked, SIGTERM);
    sigaddset(&blocked, SIGINT);
    sigprocmask(SIG_BLOCK, &blocked, &original);

    while (!stop_pending) {
        struct pollfd descriptors[2];
        int count;
        if (resize_pending) {
            resize_pending = 0;
            /* An observer must never resize the pane it is watching. */
            if (!observing) {
                get_size(&size);
                (void)kpb_resize(
                    &connection, size.ws_row, size.ws_col, size.ws_xpixel, size.ws_ypixel
                );
            }
        }
        descriptors[0].fd = connection.fd;
        descriptors[0].events = POLLIN;
        descriptors[0].revents = 0;
        descriptors[1].fd = STDIN_FILENO;
        descriptors[1].events = replay_done ? POLLIN : 0;
        descriptors[1].revents = 0;
        count = ppoll(descriptors, 2, NULL, &original);
        if (count < 0) {
            if (errno == EINTR) continue;
            exit_code = 1;
            break;
        }
        if (descriptors[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            kpb_event event;
            result = kpb_receive(&connection, buffer, sizeof buffer, &event);
            if (result != KPB_OK) {
                if (descriptors[0].revents & POLLIN) exit_code = 1;
                break;
            }
            if (event.type == KPB_EVENT_OUTPUT) {
                /* The cursor advances only by what reached stdout, so a
                 * consumer resuming from the printed cursor after a failed
                 * write is sent the undelivered bytes again. */
                size_t written = 0;
                int failed = write_counted(STDOUT_FILENO, buffer, event.size, &written);
                cursor_offset += written;
                if (failed) {
                    exit_code = 1;
                    break;
                }
            } else if (event.type == KPB_EVENT_CURSOR) {
                /* The journal rolled over while attached (protocol 3): the
                 * broker says where this stream now stands. */
                cursor_epoch = event.cursor_epoch;
                cursor_offset = event.cursor_offset;
            } else if (event.type == KPB_EVENT_RESET) {
                /* Written but deliberately not counted: it holds no journal
                 * position, and adding it would push cursor_offset past the
                 * end of what has actually been received. */
                if (write_all_fd(STDOUT_FILENO, buffer, event.size) < 0) {
                    exit_code = 1;
                    break;
                }
            } else if (event.type == KPB_EVENT_REPLAY_DONE) {
                replay_done = true;
            } else if (event.type == KPB_EVENT_EXIT) {
                exit_code = wait_status_to_exit_code(event.exit_status);
                break;
            } else if (event.type == KPB_EVENT_ERROR) {
                if (event.size) {
                    (void)write_all_fd(STDERR_FILENO, buffer, event.size);
                    (void)write_all_fd(STDERR_FILENO, "\n", 1);
                }
                exit_code = 1;
                break;
            }
        }
        /* A hangup with nothing readable is end of input: a pipe whose
         * writer is gone reports POLLHUP alone, forever, and waiting on it
         * again would spin.  Readable data is still consumed first. */
        if ((descriptors[1].revents & (POLLHUP | POLLERR | POLLNVAL)) &&
            !(descriptors[1].revents & POLLIN)) {
            break;
        }
        if (descriptors[1].revents & POLLIN) {
            ssize_t received = read(STDIN_FILENO, buffer, sizeof buffer);
            if (observing) {
                /* Read-only: local keys are consumed here, never forwarded.
                 * Ctrl-] leaves, matching the usual escape idiom. */
                if (received == 0) break;
                if (received > 0 && memchr(buffer, 0x1d, (size_t)received)) break;
                continue;
            }
            if (received > 0) {
                result = kpb_send_input(&connection, buffer, (size_t)received);
                if (result != KPB_OK) {
                    exit_code = 1;
                    break;
                }
            } else if (received == 0) {
                break;
            } else if (errno != EINTR && errno != EAGAIN) {
                exit_code = 1;
                break;
            }
        }
    }

    sigprocmask(SIG_SETMASK, &original, NULL);
    kpb_detach(&connection);
    if (have_termios) (void)tcsetattr(STDIN_FILENO, TCSANOW, &saved);
    if (track_cursor) {
        /* Where to resume from next time.  Printed to stderr so it does not
         * contaminate the pane's own output. */
        fprintf(
            stderr, "kitty-pty-broker: cursor=%llu:%llu\n",
            (unsigned long long)cursor_epoch,
            (unsigned long long)cursor_offset);
    }
    return exit_code;
}

/* EPOCH:OFFSET, fully consumed, exactly one separator. */
static int
parse_cursor(const char *text, uint64_t *epoch, uint64_t *offset) {
    const char *end;
    if (!epoch || !offset || parse_u64_prefix(text, epoch, &end) != 0 ||
        *end != ':') {
        return -1;
    }
    text = end + 1;
    return parse_u64_prefix(text, offset, &end) == 0 && *end == '\0' ? 0 : -1;
}

/* Length of the well-formed UTF-8 sequence at `text`, or 0 when the bytes
 * there are not one: a stray continuation byte, an overlong form, a
 * surrogate, a value past U+10FFFF, or a sequence cut short - the command
 * field is truncated at a byte limit and can end mid-character. */
static size_t
utf8_sequence_length(const unsigned char *text, unsigned int *codepoint) {
    unsigned int value;
    size_t length;
    size_t index;
    if (text[0] < 0x80U) {
        *codepoint = text[0];
        return 1;
    }
    if (text[0] >= 0xc2U && text[0] <= 0xdfU) {
        length = 2;
        value = text[0] & 0x1fU;
    } else if (text[0] >= 0xe0U && text[0] <= 0xefU) {
        length = 3;
        value = text[0] & 0x0fU;
    } else if (text[0] >= 0xf0U && text[0] <= 0xf4U) {
        length = 4;
        value = text[0] & 0x07U;
    } else {
        return 0;
    }
    for (index = 1; index < length; index++) {
        if ((text[index] & 0xc0U) != 0x80U) return 0;
        value = (value << 6) | (text[index] & 0x3fU);
    }
    if ((length == 3 && value < 0x800U) || (length == 4 && value < 0x10000U) ||
        value > 0x10ffffU || (value >= 0xd800U && value <= 0xdfffU)) {
        return 0;
    }
    *codepoint = value;
    return length;
}

/* A JSON string that is always valid UTF-8: malformed or truncated input
 * becomes U+FFFD rather than invalidating the whole document. */
static void
json_string(const char *value) {
    const unsigned char *cursor = (const unsigned char *)value;
    putchar('"');
    while (*cursor) {
        unsigned int codepoint;
        size_t length;
        switch (*cursor) {
            case '"': fputs("\\\"", stdout); cursor++; continue;
            case '\\': fputs("\\\\", stdout); cursor++; continue;
            case '\b': fputs("\\b", stdout); cursor++; continue;
            case '\f': fputs("\\f", stdout); cursor++; continue;
            case '\n': fputs("\\n", stdout); cursor++; continue;
            case '\r': fputs("\\r", stdout); cursor++; continue;
            case '\t': fputs("\\t", stdout); cursor++; continue;
            default: break;
        }
        length = utf8_sequence_length(cursor, &codepoint);
        if (length == 0) {
            fputs("\\ufffd", stdout);
            cursor++;
        } else if (codepoint < 0x20U || codepoint == 0x7fU ||
                   (codepoint >= 0x80U && codepoint <= 0x9fU)) {
            printf("\\u%04x", codepoint);
            cursor += length;
        } else {
            fwrite(cursor, 1, length, stdout);
            cursor += length;
        }
    }
    putchar('"');
}

/* A field for a human reading a terminal.  Control characters - C0, DEL and
 * C1 - and bytes that are not UTF-8 are shown as escapes, never sent raw, so
 * an argument cannot move the cursor, clear the screen or fake another line
 * of output.  The backslash is escaped too, so the rendering is unambiguous.
 * The status structure itself keeps the original bytes. */
static void
print_display_text(const char *value) {
    const unsigned char *cursor = (const unsigned char *)value;
    while (*cursor) {
        unsigned int codepoint;
        size_t length = utf8_sequence_length(cursor, &codepoint);
        if (length == 0) {
            printf("\\x%02x", *cursor);
            cursor++;
            continue;
        }
        if (codepoint == '\\') {
            fputs("\\\\", stdout);
        } else if (codepoint == '\n') {
            fputs("\\n", stdout);
        } else if (codepoint == '\t') {
            fputs("\\t", stdout);
        } else if (codepoint == '\r') {
            fputs("\\r", stdout);
        } else if (codepoint < 0x20U || codepoint == 0x7fU) {
            printf("\\x%02x", codepoint);
        } else if (codepoint >= 0x80U && codepoint <= 0x9fU) {
            printf("\\u%04x", codepoint);
        } else {
            fwrite(cursor, 1, length, stdout);
        }
        cursor += length;
    }
}

static const char *
transcript_error_text(int error) {
    return error == KPB_TRANSCRIPT_ERROR_BUSY ? "in use by another session" : strerror(error);
}

static const char *
transcript_state_name(int state) {
    switch (state) {
        case KPB_TRANSCRIPT_WRITING: return "writing";
        case KPB_TRANSCRIPT_FAILED: return "failed";
        default: return "off";
    }
}

/* Human output keeps its columns; a failed transcript is a warning on
 * stderr so nothing that parses stdout changes. */
static void
warn_transcript(const kpb_status *status) {
    if (status->transcript_state == KPB_TRANSCRIPT_FAILED) {
        fprintf(
            stderr, "kitty-pty-broker: %s: transcript stopped: %s\n",
            status->session_id, transcript_error_text(status->transcript_error));
    }
    if (status->journal_error) {
        fprintf(
            stderr, "kitty-pty-broker: %s: replay journal stopped: %s\n",
            status->session_id, strerror(status->journal_error));
    }
}

static void
print_status_json(const kpb_status *status) {
    fputs("{\"id\":", stdout);
    json_string(status->session_id);
    printf(
        ",\"broker_pid\":%ld,\"child_pid\":%ld,\"foreground_pgrp\":%ld"
        ",\"started_millis\":%llu,\"journal_bytes\":%llu,\"journal_epoch\":%llu"
        ",\"attached\":%s,\"replay_complete\":%s,\"rows\":%u,\"columns\":%u"
        ",\"cwd\":",
        (long)status->broker_pid,
        (long)status->child_pid,
        (long)status->foreground_pgrp,
        (unsigned long long)status->started_millis,
        (unsigned long long)status->journal_bytes,
        (unsigned long long)status->journal_epoch,
        status->attached ? "true" : "false",
        status->replay_complete ? "true" : "false",
        status->rows,
        status->columns
    );
    json_string(status->cwd);
    fputs(",\"command\":", stdout);
    json_string(status->command);
    printf(",\"transcript\":\"%s\",\"transcript_error\":", transcript_state_name(status->transcript_state));
    if (status->transcript_state == KPB_TRANSCRIPT_FAILED) {
        json_string(transcript_error_text(status->transcript_error));
    } else {
        fputs("null", stdout);
    }
    fputs(",\"journal_error\":", stdout);
    if (status->journal_error) json_string(strerror(status->journal_error));
    else fputs("null", stdout);
    putchar('}');
}

typedef struct {
    bool json;
    bool first;
} list_context;

static int
print_list_item(const kpb_status *status, void *opaque) {
    list_context *context = opaque;
    if (context->json) {
        if (!context->first) putchar(',');
        print_status_json(status);
    } else {
        printf(
            "%s\t%s\tpid=%ld\t",
            status->session_id,
            status->attached ? "attached" : "detached",
            (long)status->child_pid
        );
        print_display_text(status->command);
        putchar('\n');
        warn_transcript(status);
    }
    context->first = false;
    return 0;
}

static int
report_result(const char *operation, kpb_result result) {
    if (result == KPB_OK) return 0;
    fprintf(stderr, "kitty-pty-broker: %s: %s", operation, kpb_result_string(result));
    if (result == KPB_ERR_SYSTEM || result == KPB_ERR_CHILD) {
        fprintf(stderr, ": %s", strerror(errno));
    }
    fputc('\n', stderr);
    return 1;
}

static void
usage(FILE *stream) {
    fputs(
        "usage:\n"
        "  kitty-pty-broker [--runtime-dir DIR] run [--id ID] [--journal-limit BYTES]\n"
        "                   [--transcript PATH] [--transcript-limit BYTES]\n"
        "                   [--transcript-graphics elide|keep] -- COMMAND [ARG...]\n"
        "  kitty-pty-broker [--runtime-dir DIR] attach ID [--resume EPOCH:OFFSET]\n"
        "  kitty-pty-broker [--runtime-dir DIR] observe ID [--from EPOCH:OFFSET]\n"
        "  kitty-pty-broker [--runtime-dir DIR] list [--json]\n"
        "  kitty-pty-broker [--runtime-dir DIR] status ID [--json]\n"
        "  kitty-pty-broker [--runtime-dir DIR] kill ID\n"
        "  kitty-pty-broker [--runtime-dir DIR] tui\n"
        "  kitty-pty-broker version\n",
        stream
    );
}

int
main(int argc, char **argv) {
    char runtime_buffer[KPB_PATH_MAX];
    char cwd_buffer[KPB_PATH_MAX];
    const char *runtime_dir = NULL;
    const char *command;
    int index = 1;
    if (index < argc && strcmp(argv[index], "--runtime-dir") == 0) {
        if (index + 1 >= argc) {
            usage(stderr);
            return 2;
        }
        runtime_dir = argv[index + 1];
        index += 2;
    }
    if (!runtime_dir) runtime_dir = default_runtime(runtime_buffer);
    if (!runtime_dir || index >= argc) {
        usage(stderr);
        return 2;
    }
    command = argv[index++];
    if (strcmp(command, "version") == 0) {
        printf(
            "%d.%d.%d protocol=%d protocol-max=%d\n",
            KPB_VERSION_MAJOR, KPB_VERSION_MINOR, KPB_VERSION_PATCH,
            kpb_protocol_version(), kpb_protocol_version_max());
        return 0;
    }
    if (strcmp(command, "run") == 0) {
        kpb_connection connection;
        kpb_spawn_options options;
        kpb_status status;
        struct winsize size;
        char generated[KPB_SESSION_ID_MAX + 1];
        const char *id = NULL;
        const char *cwd;
        kpb_result result;
        kpb_spawn_options_init(&options);
        while (index < argc && strcmp(argv[index], "--") != 0) {
            if (strcmp(argv[index], "--id") == 0 && index + 1 < argc) {
                id = argv[index + 1];
                index += 2;
            } else if (strcmp(argv[index], "--journal-limit") == 0 && index + 1 < argc) {
                uint64_t value;
                if (parse_storage_limit(argv[index + 1], &value) != 0) {
                    fprintf(stderr, "kitty-pty-broker: invalid journal limit\n");
                    return 2;
                }
                options.journal_limit = value;
                index += 2;
            } else if (strcmp(argv[index], "--transcript") == 0 && index + 1 < argc) {
                if (argv[index + 1][0] != '/') {
                    fprintf(stderr, "kitty-pty-broker: transcript path must be absolute\n");
                    return 2;
                }
                options.transcript_path = argv[index + 1];
                index += 2;
            } else if (strcmp(argv[index], "--transcript-limit") == 0 && index + 1 < argc) {
                uint64_t value;
                if (parse_storage_limit(argv[index + 1], &value) != 0) {
                    fprintf(stderr, "kitty-pty-broker: invalid transcript limit\n");
                    return 2;
                }
                options.transcript_limit = value;
                index += 2;
            } else if (strcmp(argv[index], "--transcript-graphics") == 0 && index + 1 < argc) {
                if (strcmp(argv[index + 1], "elide") == 0) {
                    options.transcript_graphics = KPB_TRANSCRIPT_GRAPHICS_ELIDE;
                } else if (strcmp(argv[index + 1], "keep") == 0) {
                    options.transcript_graphics = KPB_TRANSCRIPT_GRAPHICS_KEEP;
                } else {
                    fprintf(stderr, "kitty-pty-broker: transcript graphics must be elide or keep\n");
                    return 2;
                }
                index += 2;
            } else {
                usage(stderr);
                return 2;
            }
        }
        if (index >= argc || strcmp(argv[index], "--") != 0 || index + 1 >= argc) {
            usage(stderr);
            return 2;
        }
        index++;
        if (!id) {
            result = kpb_generate_session_id(generated);
            if (result != KPB_OK) return report_result("generate session id", result);
            id = generated;
        }
        cwd = getcwd(cwd_buffer, sizeof cwd_buffer);
        if (!cwd) return report_result("get current directory", KPB_ERR_SYSTEM);
        get_size(&size);
        options.runtime_dir = runtime_dir;
        options.session_id = id;
        options.cwd = cwd;
        options.argv = &argv[index];
        options.rows = size.ws_row;
        options.columns = size.ws_col;
        options.xpixel = size.ws_xpixel;
        options.ypixel = size.ws_ypixel;
        /* Attached as part of the spawn, so a command that exits at once
         * still delivers its output and exit status to this terminal. */
        result = kpb_spawn_attached(&options, &status, &connection);
        if (result != KPB_OK) return report_result("start session", result);
        if (status.transcript_state == KPB_TRANSCRIPT_FAILED) {
            /* The pane runs regardless; say once, before the bridge takes the
             * terminal, that its history is not being kept. */
            fprintf(
                stderr, "kitty-pty-broker: transcript %s: %s; continuing without it\n",
                options.transcript_path, transcript_error_text(status.transcript_error));
        }
        return bridge(runtime_dir, id, NULL, &connection);
    }
    if (strcmp(command, "observe") == 0) {
        kpb_attach_options options;
        kpb_attach_options_init(&options);
        options.mode = KPB_ATTACH_OBSERVE;
        if (index >= argc) {
            usage(stderr);
            return 2;
        }
        {
            const char *session_id = argv[index++];
            if (index < argc) {
                if (strcmp(argv[index], "--from") != 0 || index + 1 >= argc ||
                    parse_cursor(
                        argv[index + 1],
                        &options.resume_epoch, &options.resume_offset) != 0) {
                    usage(stderr);
                    return 2;
                }
                options.resume = 1;
                index += 2;
            }
            if (index != argc) {
                usage(stderr);
                return 2;
            }
            return bridge(runtime_dir, session_id, &options, NULL);
        }
    }
    if (strcmp(command, "attach") == 0) {
        const char *session_id;
        if (index >= argc) {
            usage(stderr);
            return 2;
        }
        session_id = argv[index++];
        /* Plain `attach ID` still emits a version-1 attach, so the shipped
         * path is unchanged and works against any broker. */
        if (index == argc) return bridge(runtime_dir, session_id, NULL, NULL);
        {
            kpb_attach_options options;
            kpb_attach_options_init(&options);
            if (strcmp(argv[index], "--resume") != 0 || index + 1 >= argc ||
                parse_cursor(
                    argv[index + 1],
                    &options.resume_epoch, &options.resume_offset) != 0 ||
                index + 2 != argc) {
                usage(stderr);
                return 2;
            }
            options.resume = 1;
            return bridge(runtime_dir, session_id, &options, NULL);
        }
    }
    if (strcmp(command, "tui") == 0) {
        char session_id[KPB_SESSION_ID_MAX + 1];
        int tui_result;
        if (index != argc) {
            usage(stderr);
            return 2;
        }
        tui_result = kpb_tui_run(runtime_dir, session_id);
        if (tui_result == KPB_TUI_ATTACH) {
            resize_pending = 0;
            stop_pending = 0;
            return bridge(runtime_dir, session_id, NULL, NULL);
        }
        return tui_result == KPB_TUI_QUIT ? 0 : 1;
    }
    if (strcmp(command, "kill") == 0) {
        kpb_result result;
        if (index + 1 != argc) {
            usage(stderr);
            return 2;
        }
        result = kpb_terminate(runtime_dir, argv[index]);
        return report_result("kill session", result);
    }
    if (strcmp(command, "status") == 0) {
        kpb_status status;
        bool json = false;
        const char *session_id;
        kpb_result result;
        if (index >= argc) {
            usage(stderr);
            return 2;
        }
        session_id = argv[index++];
        if (index < argc && strcmp(argv[index], "--json") == 0) {
            json = true;
            index++;
        }
        if (index != argc) {
            usage(stderr);
            return 2;
        }
        result = kpb_query_status(runtime_dir, session_id, &status);
        if (result != KPB_OK) return report_result("query session", result);
        if (json) {
            print_status_json(&status);
            putchar('\n');
        } else {
            list_context context = {.json = false, .first = true};
            print_list_item(&status, &context);
        }
        return 0;
    }
    if (strcmp(command, "list") == 0) {
        list_context context = {.json = false, .first = true};
        kpb_result result;
        if (index < argc && strcmp(argv[index], "--json") == 0) {
            context.json = true;
            index++;
        }
        if (index != argc) {
            usage(stderr);
            return 2;
        }
        if (context.json) putchar('[');
        result = kpb_list(runtime_dir, print_list_item, &context);
        if (context.json) puts("]");
        return report_result("list sessions", result);
    }
    usage(stderr);
    return 2;
}
