use ../../util/test.nu *

# Resolving an ID does not require retrieving the object.
let local = server spawn
let id = tg put 'tg.file("hello")' | referent node
assert equal (tg resolve $id | referent node) $id
let path = artifact { "hello.txt": "hello" }
let expected = tg checkin $path | referent node
assert equal (tg resolve $path | referent node) $expected

let resolved = tg resolve $path --raw | from json
assert equal ($resolved.referent | referent node) $expected
let result = tg --verbose get $path --raw | complete
success $result
assert ($result.stderr | str contains $expected)
assert equal ($result.stdout | from json | get kind) object
let normal = tg get --no-quiet $path --raw | complete
success $normal
assert equal $normal.stderr ""
assert equal $normal.stdout $result.stdout
let quiet = tg --quiet get $path --raw | complete
success $quiet
assert equal $quiet.stderr ""
assert equal $quiet.stdout $result.stdout

for prefix in [idx sch] {
 let id = $"($prefix)_0000000000000000000000000000"
 assert equal (tg resolve $id | referent node) $id
 let output = tg get $id --raw | complete
 failure $output
 assert ($output.stderr | str contains "does not support retrieval")
}
