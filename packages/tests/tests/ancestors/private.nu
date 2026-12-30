use ../../util/test.nu *

# Reading a shared file does not expose another user's private directory.
let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	verification: { permissions: { max_ancestor_visits: 2 } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let directory = tg --token $alice.token put 'tg.directory({ "private": tg.file("shared") })' | referent node
let file = tg --token $bob.token put 'tg.file("shared")' | referent node
tg --token $alice.token index
assert equal (tg --token $alice.token ancestors $file --until directory --json | from json) [[$directory]]
assert equal (tg --token $bob.token ancestors $file --until directory --json | from json) []

assert equal (tg --token $bob.token tree --ancestors $file | ansi strip | str trim) $file

# When the visit limit is reached, a cursor must not reveal either private directory.
let other = tg --token $alice.token put 'tg.directory({ "other": tg.file("shared") })' | referent node
tg --token $alice.token index
let result = tg --token $bob.token ancestors $file --until process --raw | complete
failure $result
for id in [$directory $other] {
	assert ($id not-in $result.stdout)
	assert ($id not-in $result.stderr)
}
