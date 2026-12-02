#!/bin/sh
set -eu
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
make install PREFIX="$stage"
env -u LD_LIBRARY_PATH "$stage/bin/kitty-pty-broker" version
