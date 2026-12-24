use ../../util/test.nu *

# Archiving and extracting a directory with an executable file as zip preserves the executable bit.

let local = server spawn

let dir = tg put 'tg.directory({ "tool": tg.file({ "contents": tg.blob("#!/bin/sh"), "executable": true }) })' | referent node

let blob = tg archive --format zip $dir
let extracted = tg extract $blob
assert equal $extracted $dir "the extracted directory should equal the original"
