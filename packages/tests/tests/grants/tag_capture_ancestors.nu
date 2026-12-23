use ../../util/test.nu *

# Capture a file reached through a directory that only the source user can read.
let token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	indexer: { capture: { delegation_ttl: 60 } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "file": tg.file("hinted") }) })' | referent node
let file = tg --token $token resolve $'($root)?get=dir/file' | str trim
let id = $file | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
tg --token $alice.token object get $root | ignore
failure (tg --token $alice.token object get $id | complete)

# Only the file's verified path supplies access at tag creation.
tg --token $alice.token tag put hinted $file --public
tg --token $token index
advance_time $local 2min
tg --token $token clean
failure (tg --token $bob.token get $root | complete)
assert equal (tg --token $bob.token read hinted) hinted
