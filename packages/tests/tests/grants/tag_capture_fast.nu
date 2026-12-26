use ../../util/test.nu *

# A public tag retains subtree access after cached permissions expire.

let root_token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	indexer: { capture: { delegation_ttl: 60 } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let directory = tg --token $alice.token put 'tg.directory({"file":tg.file("fast")})' | referent node
tg --token $root_token index

let tagged = tg --token $alice.token tag put fast $directory --public | complete
success $tagged
tg --token $root_token index --database

# Expire cached permissions.
advance_time $local 2min
tg --token $root_token clean
success (tg --token $bob.token get $directory --depth inf | complete) "the tag must preserve access to the entire subtree."
