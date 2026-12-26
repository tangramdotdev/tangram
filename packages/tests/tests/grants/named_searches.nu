use ../../util/test.nu *

# Default ancestor searches resolve direct and nested organization membership.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let carol = tg login --raw --name carol | from json

tg --token $token organization create acme | ignore
tg --token $token group create acme/project | ignore
let inner = tg --token $token group create inner | from json
let outer = tg --token $token group create outer | from json
tg --token $token group members add inner $bob.user.id
tg --token $token group members add outer $inner.id
tg --token $token organization members add acme $alice.user.id
tg --token $token organization members add acme $outer.id
let file = tg --token $token put 'tg.file("hello")' | referent node
tg --token $token tag put acme/project/tag $file
tg --token $token index

# Following the tag supplies the object's permission without an object search.
for member in [$alice $bob] {
	failure (tg --token $member.token get $file | complete)
	success (tg --token $member.token get acme/project/tag | complete)
	assert equal (tg --token $member.token read acme/project/tag) hello
}
failure (tg --token $carol.token read acme/project/tag | complete)
