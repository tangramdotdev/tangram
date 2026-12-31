use ../../util/test.nu *

# The raw object response preserves the raw bytes and optional metadata.
let local = server spawn
let id = tg put 'tg.file("hello")' | referent node
tg index
let header = tg metadata $id --table | lines | get 1
assert equal ($header | split row "│" | str trim) ["" "" COUNT DEPTH SIZE SOLVABLE SOLVED ""]
let rows = tg object metadata $id --columns size,count --table | lines
assert equal ($rows.1 | split row "│" | str trim) ["" "" SIZE COUNT ""]
assert equal ($rows.3 | split row "│" | get 1 | str trim) Node
assert equal ($rows.4 | split row "│" | get 1 | str trim) Subtree
failure (tg metadata $id --columns scope | complete)
let bytes = tg object get --bytes $id | into binary
let full = tg object get --raw --metadata --availability $id | from json
assert equal ($full.bytes | decode base64) $bytes
assert ("metadata" in $full)
assert ("availability" in $full)
assert ("permissions" in $full)
failure (tg object get --raw --table $id | complete)
assert equal (tg get --raw --metadata --availability $id | from json) {kind: object, value: $full}
failure (tg get --fields id $id | complete)
failure (tg object get --fields bytes $id | complete)
failure (tg object get --bytes --raw $id | complete)

# Both commands print TGON by default and keep serialized bytes separate.
let tgon = tg object get $id
assert ($tgon | str starts-with "tg.file(")
assert equal (tg object get --print=tgon $id) $tgon
assert equal (tg get $id) $tgon
assert equal (tg get --print=tgon $id) $tgon
assert equal (tg get --bytes $id | into binary) $bytes
for flag in [--json --print=json --table --print=string] {
	failure (tg object get $flag $id | complete)
	failure (tg get $flag $id | complete)
}
for flag in [--blobs --plain --depth=1 --json --pretty --print=tgon --raw --table] {
	failure (tg object get --bytes $flag $id | complete)
	failure (tg get --bytes $flag $id | complete)
}
for flag in [--blobs --depth=1] {
	failure (tg object get --raw $flag $id | complete)
	failure (tg get --raw $flag $id | complete)
	let conflict = tg get --fields id $flag /nonexistent/path/nowhere | complete
	failure $conflict
	assert ($conflict.stderr | str contains 'cannot combine --fields with --blobs or --depth')
}
failure (tg object get --raw --print=tgon $id | complete)
failure (tg get --raw --print=tgon $id | complete)

# Expand a requested blob by default, but keep file contents behind --blobs.
let blob = "hello" | tg write | referent node
assert equal (tg get $blob) 'tg.blob("hello")'
assert equal (tg object get $blob) 'tg.blob("hello")'
assert equal (tg get $blob --depth=0) $blob
assert equal (tg object get $blob -D 0) $blob
assert (tg get $id -D inf | str contains $blob)
assert equal (tg get $id --depth=inf --blobs) 'tg.file("hello")'
assert equal (tg object get --print=tgon -D inf --blobs $id) 'tg.file("hello")'
