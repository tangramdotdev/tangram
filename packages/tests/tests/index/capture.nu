use ../../util/test.nu *

# Indexing with --capture returns only after a tag's permissions are captured, so another user's access outlives the delegation.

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
let object = tg --token $alice.token put 'tg.file("captured")' | referent node
tg --token $alice.token tag put captured $object --public
tg --token $root_token index --capture --database

# Expire every delegation and source proof, so that only the captured permission grants access.
advance_time $local 2min
tg --token $root_token clean
success (tg --token $bob.token get --bytes $object | complete) "the captured permission must grant access to the object"
