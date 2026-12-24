use ../../util/test.nu *

# Archiving and extracting an empty directory as zip roundtrips to the original directory.

let local = server spawn

let dir = tg put 'tg.directory({})' | referent node

let blob = tg archive --format zip $dir
let extracted = tg extract $blob
assert equal $extracted $dir "the extracted directory should equal the original"
