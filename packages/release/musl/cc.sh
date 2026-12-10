#!/bin/sh
# Link with libgcc, which has the `__clear_cache` that V8 calls on aarch64, because Rust does not link it statically on musl.
exec cc "$@" -lgcc
