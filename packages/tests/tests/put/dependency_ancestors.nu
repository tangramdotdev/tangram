use ../../util/test.nu *

# Ancestors do not distinguish file dependencies.

let local = server spawn
let parent = tg put 'tg.file("parent")' | referent node
let plain = 'tg.file({ "contents": tg.blob("x"), "dependencies": { "dep": { "node": tg.file("d") } } })'
let duplicate = 'tg.file({ "contents": tg.blob("x"), "dependencies": { "dep": { "node": tg.file("d") }, "dep?ancestors[0]=PARENT": { "node": tg.file("d") } } })' | str replace PARENT $parent
assert equal (tg put $duplicate) (tg put $plain)

# Reject conflicting targets instead of choosing one by map order.
let conflict = $duplicate | str replace '"dep": { "node": tg.file("d") }' '"dep": null'
let result = tg put $conflict | complete
failure $result
assert ($result.stderr | str contains "conflicting dependencies")

# Raw object bytes must already have canonical dependency keys.
let contents = tg put 'tg.blob("x")' | referent node
let raw = { contents: $contents, dependencies: { 'dep?ancestors[0]=PARENT': null } } | to json --raw | str replace PARENT $parent
failure (tg put --bytes --kind fil $raw | complete)
