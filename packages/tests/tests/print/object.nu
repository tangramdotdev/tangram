use ../../util/test.nu *

# The verbose object response preserves the raw bytes and optional metadata.
let local = server spawn
let id = tg put 'tg.file("hello")' | referent node
tg index
let bytes = tg object get --bytes $id | into binary
let full = tg object get --verbose --metadata --availability --json $id | from json
assert equal ($full.bytes | decode base64) $bytes
assert ("metadata" in $full)
assert ("availability" in $full)
assert ("permissions" in $full)
let table = tg object get --verbose --metadata --availability --table $id
assert ($table | str contains "│ Bytes")
assert ($table | str contains "│ Permissions")
assert equal (tg get --verbose --metadata --availability --json $id | from json) $full
failure (tg get --fields id $id | complete)
failure (tg object get --fields bytes $id | complete)
failure (tg object get --bytes --verbose $id | complete)
