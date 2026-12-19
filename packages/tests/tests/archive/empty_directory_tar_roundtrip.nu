use ../../util/test.nu *

# Archiving and extracting an empty directory as tar roundtrips to the original directory.

let local = server spawn

let dir = tg put 'tg.directory({})' | referent node

let blob = tg archive --format tar $dir | str trim
let extracted = tg extract $blob | str trim
assert equal $extracted $dir "the extracted directory should equal the original"
