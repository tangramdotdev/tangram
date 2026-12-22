use ../../util/test.nu *

# Resolving an ID does not require retrieving the object.
let local = server spawn
let id = tg put 'tg.file("hello")' | referent node
assert equal (tg resolve $id | referent node) $id
let path = artifact { "hello.txt": "hello" }
let expected = tg checkin $path | referent node
assert equal (tg resolve $path | referent node) $expected
