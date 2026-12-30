use ../../util/test.nu *

# Producing an input directory can give the process stronger permissions than it had at spawn.

let root_token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	indexer: { capture: { delegation_ttl: 60 } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
	sync: { permission_ttl: 60 }
	verification: { permissions: { searches: { unnamed: { initial: false } } } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let carol = tg login --raw --name carol | from json
let directory = tg --token $root_token put 'tg.directory({"file":tg.file("best")})' | referent node
tg --token $root_token grant $alice.user.id object_node $directory
tg --token $root_token index --database
let source = 'export default function recreate(_input: tg.Directory) { return tg.directory({file: tg.file("best")}); }'
let module = artifact { tangram.ts: $source }
let process = tg --token $alice.token build --detach $module --arg-value $directory | referent node
let finished = tg --token $alice.token wait $process | from json
assert equal $finished.exit 0
assert equal ($finished.output.value | referent node) $directory

# Wait for the capture, then remove the temporary permissions and delegations.
tg --token $alice.token grant $bob.user.id process_node_output_objects $process | ignore
tg --token $root_token tag put retained $process
tg --token $root_token index --capture --database
advance_time $local 2min
tg --token $root_token clean
tg --token $root_token index

# Bob can delegate the directory subtree only if capture preserved the subtree permission.
let delegated = tg --token $bob.token grant $carol.user.id object_subtree $directory | complete
success $delegated
