use ../../util/test.nu *

# The raw object response preserves the raw bytes and optional metadata.
let local = server spawn
let id = tg put 'tg.file("hello")' | referent node
tg index
let bytes = tg object get --bytes $id | into binary
let full = tg object get --raw --metadata --availability $id | from json
assert equal ($full.bytes | decode base64) $bytes
assert ("metadata" in $full)
assert ("availability" in $full)
assert ("permissions" in $full)
failure (tg object get --raw --table $id | complete)
assert equal (tg get --raw --metadata --availability $id | from json) $full
failure (tg get --fields id $id | complete)
failure (tg object get --fields bytes $id | complete)
failure (tg object get --bytes --raw $id | complete)
