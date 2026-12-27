use ../../util/test.nu *

let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: (random chars) }, users: { providers: { insecure: true } } }
	object: { permission_ttl: 60 }
	verification: { permissions: { searches: { unnamed: false }, cache: { ttl: 60, named_ttl: 60 } } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let bob = tg --url $remote.url login --raw --name bob | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url, token: $bob.token } } }
}
let lib = artifact { tangram.ts: 'export default () => "hello";' }
let root = tg --url $remote.url --token $alice.token checkin $lib | referent node
tg --url $remote.url --token $alice.token group create lib | ignore
tg --url $remote.url --token $alice.token tag put lib/1.0.0 $root
tg --url $remote.url --token $alice.token grant $bob.user.id read lib | ignore
tg --url $remote.url --token $alice.token index

# Cache the match without fetching the package, then expire the remote grants.
let matches = tg --url $local.url match --no-groups --no-users --no-secrets --no-organizations --reverse 'lib/^1' --json | from json
assert equal $matches.0.target $root
advance_time $remote 2min
failure (tg --url $remote.url --token $bob.token object get $root | complete)

# The solver must use the matched tag to read the dependency.
let path = artifact { tangram.ts: 'import lib from "lib/^1"; export default () => lib();' }
success (tg --url $local.url checkin $path | complete)
let lock = open ($path | path join tangram.lock) | from json
let dependency = $lock.nodes.1.dependencies."lib/^1"
assert equal ($dependency | referent option id) $root
assert equal ($dependency | referent option tag) lib/1.0.0
