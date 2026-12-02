CC ?= cc
AR ?= ar
FUZZ_CC ?= clang
BUILD_DIR ?= build
PREFIX ?= /usr/local

CPPFLAGS += -D_FORTIFY_SOURCE=2 -Iinclude -Isrc
CFLAGS ?= -O2
CFLAGS += -std=c11 -Wall -Wextra -Wpedantic -Werror -fPIC
LDFLAGS ?=
LDLIBS += -lutil

LIB_OBJECT := $(BUILD_DIR)/kitty_pty_broker.o
CLI_OBJECT := $(BUILD_DIR)/main.o
TUI_OBJECT := $(BUILD_DIR)/tui.o
TEST_OBJECT := $(BUILD_DIR)/test_broker.o
BENCHMARK_OBJECT := $(BUILD_DIR)/benchmark_broker.o
STATIC_LIB := $(BUILD_DIR)/libkitty-pty-broker.a
SHARED_LIB := $(BUILD_DIR)/libkitty-pty-broker.so
CLI := $(BUILD_DIR)/kitty-pty-broker
TEST := $(BUILD_DIR)/test-broker
RECORDED_TEST := $(BUILD_DIR)/test-recorded
CHILDREN_TEST := $(BUILD_DIR)/test-children
SELECTOR_TRANSPORT := $(BUILD_DIR)/selector-transport
BENCHMARK := $(BUILD_DIR)/benchmark-broker
FUZZ := $(BUILD_DIR)/fuzz-protocol
FUZZ_PARSERS := $(BUILD_DIR)/fuzz-parsers
FUZZ_SECONDS ?= 15
SANITIZE_BUILD_DIR ?= $(BUILD_DIR)/sanitize

.PHONY: all benchmark clean compatibility fuzz install sanitize test test-install

all: $(STATIC_LIB) $(SHARED_LIB) $(CLI)

$(BUILD_DIR):
	mkdir -p "$@"

$(LIB_OBJECT): src/kitty_pty_broker.c src/selector.inc src/internal.h src/protocol.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) -c "$<" -o "$@"

$(CLI_OBJECT): src/main.c src/internal.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) -c "$<" -o "$@"

$(TUI_OBJECT): src/tui.c src/tui.h src/internal.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) -c "$<" -o "$@"

$(TEST_OBJECT): tests/test_broker.c src/protocol.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) -c "$<" -o "$@"

$(BENCHMARK_OBJECT): tests/benchmark_broker.c src/internal.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) -c "$<" -o "$@"

$(STATIC_LIB): $(LIB_OBJECT)
	$(AR) rcs "$@" "$<"

$(SHARED_LIB): $(LIB_OBJECT)
	$(CC) -shared $(LDFLAGS) -Wl,-soname,libkitty-pty-broker.so -o "$@" "$<" $(LDLIBS)

$(CLI): $(CLI_OBJECT) $(TUI_OBJECT) $(SHARED_LIB) Makefile
	$(CC) $(LDFLAGS) -Wl,-rpath,'$$ORIGIN:$$ORIGIN/../lib' -o "$@" $(CLI_OBJECT) $(TUI_OBJECT) -L$(BUILD_DIR) -lkitty-pty-broker $(LDLIBS)

$(TEST): $(TEST_OBJECT) $(SHARED_LIB)
	$(CC) $(LDFLAGS) -Wl,-rpath,'$$ORIGIN' -o "$@" $(TEST_OBJECT) -L$(BUILD_DIR) -lkitty-pty-broker $(LDLIBS)

$(RECORDED_TEST): tests/test_recorded.c src/kitty_pty_broker.c src/selector.inc src/internal.h src/protocol.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) tests/test_recorded.c -o "$@" $(LDLIBS)

$(CHILDREN_TEST): tests/test_children.c src/kitty_pty_broker.c src/selector.inc src/internal.h src/protocol.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) tests/test_children.c -o "$@" $(LDLIBS)

$(BENCHMARK): $(BENCHMARK_OBJECT) $(SHARED_LIB)
	$(CC) $(LDFLAGS) -Wl,-rpath,'$$ORIGIN' -o "$@" $(BENCHMARK_OBJECT) -L$(BUILD_DIR) -lkitty-pty-broker $(LDLIBS)

TEST_ENVIRONMENT ?=

$(SELECTOR_TRANSPORT): tests/selector_transport.c src/kitty_pty_broker.c src/selector.inc src/internal.h src/protocol.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) tests/selector_transport.c -o "$@" $(LDLIBS)

test: $(TEST) $(RECORDED_TEST) $(CHILDREN_TEST) $(SELECTOR_TRANSPORT) $(CLI)
	python3 tests/test_sanitizer_gate.py
	sh tests/test_docs.sh
	$(TEST_ENVIRONMENT) "$(TEST)"
	$(TEST_ENVIRONMENT) "$(RECORDED_TEST)"
	$(TEST_ENVIRONMENT) "$(CHILDREN_TEST)"
	$(TEST_ENVIRONMENT) python3 tests/test_recorded.py "$(CLI)"
	$(TEST_ENVIRONMENT) python3 tests/test_selector.py "$(CLI)"
	$(TEST_ENVIRONMENT) python3 tests/test_drain.py "$(CLI)"
	sh tests/test_cli.sh "$(CLI)"

benchmark: $(BENCHMARK)
	"$(BENCHMARK)"

compatibility:
	MAKE="$(MAKE)" ./tests/mixed_version.sh
	MAKE="$(MAKE)" ./tests/terminate_compat.sh
	MAKE="$(MAKE)" python3 tests/test_recorded_compat.py
	MAKE="$(MAKE)" bash tests/selector_compat.sh

$(FUZZ): tests/fuzz_protocol.c src/kitty_pty_broker.c src/selector.inc src/internal.h src/protocol.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(FUZZ_CC) $(CPPFLAGS) -O1 -g -std=c11 -Wall -Wextra -Wpedantic -Werror \
		-fsanitize=fuzzer,address,undefined \
		tests/fuzz_protocol.c src/kitty_pty_broker.c -o "$@" $(LDLIBS)

$(FUZZ_PARSERS): tests/fuzz_parsers.c src/kitty_pty_broker.c src/selector.inc src/internal.h src/protocol.h include/kitty_pty_broker.h | $(BUILD_DIR)
	$(FUZZ_CC) $(CPPFLAGS) -O1 -g -std=c11 -Wall -Wextra -Wpedantic -Werror \
		-fsanitize=fuzzer,address,undefined \
		tests/fuzz_parsers.c -o "$@" $(LDLIBS)

# The protocol parser (kpb_receive) and the parsers behind list and the reaped
# archive each get FUZZ_SECONDS.
fuzz: $(FUZZ) $(FUZZ_PARSERS)
	"$(FUZZ)" -max_total_time=$(FUZZ_SECONDS) -timeout=2 -max_len=65536
	"$(FUZZ_PARSERS)" -max_total_time=$(FUZZ_SECONDS) -timeout=2 -max_len=65536

# The broker dup2s /dev/null over stderr and leaves through _exit, so a
# sanitizer report raised inside it would otherwise be written to nowhere and
# the run would look clean.  Redirect reports to files and fail if any appear.
sanitize:
	$(MAKE) BUILD_DIR="$(SANITIZE_BUILD_DIR)" clean
	$(MAKE) BUILD_DIR="$(SANITIZE_BUILD_DIR)" \
		CFLAGS="-O1 -g -std=c11 -Wall -Wextra -Wpedantic -Werror -fPIC -fsanitize=address,undefined" \
		LDFLAGS="-fsanitize=address,undefined" \
		TEST_ENVIRONMENT="ASAN_OPTIONS=log_path=$(SANITIZE_BUILD_DIR)/asan UBSAN_OPTIONS=log_path=$(SANITIZE_BUILD_DIR)/ubsan:halt_on_error=1:print_stacktrace=1" \
		test
	$(MAKE) check-sanitizer-reports SANITIZE_BUILD_DIR="$(SANITIZE_BUILD_DIR)"

.PHONY: check-sanitizer-reports test-sanitizer-gate
check-sanitizer-reports:
	@found=0; \
	for report in "$(SANITIZE_BUILD_DIR)"/asan.* "$(SANITIZE_BUILD_DIR)"/ubsan.*; do \
		[ -e "$$report" ] || continue; \
		found=1; \
		echo "sanitizer report: $$report" >&2; cat "$$report" >&2; \
	done; \
	[ "$$found" -eq 0 ] || exit 1
	@echo "no sanitizer reports"

test-sanitizer-gate:
	python3 tests/test_sanitizer_gate.py

install: all
	install -d "$(DESTDIR)$(PREFIX)/include" "$(DESTDIR)$(PREFIX)/lib" "$(DESTDIR)$(PREFIX)/bin"
	install -m 0644 include/kitty_pty_broker.h "$(DESTDIR)$(PREFIX)/include/"
	install -m 0644 "$(STATIC_LIB)" "$(DESTDIR)$(PREFIX)/lib/"
	install -m 0755 "$(SHARED_LIB)" "$(DESTDIR)$(PREFIX)/lib/"
	install -m 0755 "$(CLI)" "$(DESTDIR)$(PREFIX)/bin/"

clean:
	rm -rf -- "$(BUILD_DIR)"

# Exercise the installed layout without a system library search path override.
test-install: all
	python3 tests/test_install.py "$(abspath $(BUILD_DIR))"
