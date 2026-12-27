use ../../util/test.nu *

# Listing merges public, user, and nested group permissions before applying the limit.
let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let file = tg --token $alice.token put 'tg.file("contents")' | referent node
let inner = tg --token $alice.token group create inner | from json
let outer = tg --token $alice.token group create outer | from json
tg --token $alice.token group members add inner $bob.user.id
tg --token $alice.token group members add outer $inner.id
for name in [a b c d] {
	tg --token $alice.token tag put -p $"project/($name)" $file
}
tg --token $alice.token grant public read project/a
tg --token $alice.token grant $outer.id read project/a
tg --token $alice.token grant $outer.id read project/b
tg --token $alice.token grant $bob.user.id read project/c
let args = [--token $bob.token list --local --all --limit 2 project]
assert equal (tg ...$args | from json | get specifier) [project/a project/b project/c]
tg --token $alice.token group members remove inner $bob.user.id
assert equal (tg ...$args | from json | get specifier) [project/a project/c]
