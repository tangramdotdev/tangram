use ../../util/test.nu *

# The LMDB permission cache retains a child's permission across a restart without a near cache or a graph search.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	cache: { kind: lmdb }
	verification: { permissions: { searches: false, cache: { enabled: true, near_cache_capacity: 0 } } }
}
let alice = tg login --raw --name alice | from json
let root = tg --token $token put 'tg.directory({ "file": tg.file("hello") })' | referent node
let file = tg --token $token object children $root | from json | first | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
failure (tg --token $alice.token object get $file | complete)
tg --token $alice.token object get $root | ignore

let local = server restart $local
let alice = tg login --raw --name alice | from json
success (tg --token $alice.token object get $file | complete)
