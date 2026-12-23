use ../../util/test.nu *

# Resolve as root so the builder has never read the module or its parent.
let token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	indexer: { capture: { delegation_ttl: 60 } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
	sync: { permission_ttl: 60 }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "tangram.ts": tg.file("export default () => 42;") }) })' | referent node
let reference = tg --token $token resolve $'($root)?get=dir/tangram.ts' | str trim
let module = $reference | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
tg --token $alice.token object get $root | ignore
failure (tg --token $alice.token object get $module | complete)

# The first build must succeed without a separate read to warm the module's permissions.
let process = tg --token $alice.token build --detach $reference | referent node
let outcome = tg --token $alice.token wait $process | from json
assert equal $outcome.exit 0
assert equal $outcome.output 42

# After temporary permissions expire, the process must still provide its captured module to Bob.
for permission in [process_node process_node_command_objects] {
	tg --token $token grant $bob.user.id $permission $process | ignore
}
tg --token $token tag put retained $process
tg --token $token index --database
advance_time $local 2min
tg --token $token clean
failure (tg --token $bob.token object get $module | complete)
tg --token $bob.token process get $process | ignore
assert equal (tg --token $bob.token read $module) 'export default () => 42;'
failure (tg --token $bob.token object get $root | complete)
