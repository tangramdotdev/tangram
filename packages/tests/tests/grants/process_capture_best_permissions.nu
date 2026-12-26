use ../../util/test.nu *

# Capture retains subtree access even when a node permission is already cached.

let root_token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	checkpoints: true
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	indexer: { capture: { delegation_ttl: 60 } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
	verification: { permissions: { searches: { unnamed: { initial: false } } } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let carol = tg login --raw --name carol | from json
let directory = tg --token $root_token put 'tg.directory({"file":tg.file("best")})' | referent node
let file = tg --token $root_token object children $directory | from json | first | referent node
tg --token $root_token grant $alice.user.id object_node $directory
tg --token $root_token index --database
tg --token $alice.token get --bytes $directory | ignore
tg --token $root_token grant $alice.user.id object_subtree $directory | ignore
tg --token $root_token index --database
tg --token $alice.token get --bytes $directory | ignore

let params = { resource: $file } | to json --raw
let written = tg --token $root_token checkpoint watch capture.written --params $params | from json | get watch
let source = 'export default function passthrough(file: tg.File) { return file; }'
let module = artifact { tangram.ts: $source }
let process = tg --token $alice.token build --detach $module --arg-value $file | referent node
let finished = tg --token $alice.token wait $process | from json
assert equal $finished.exit 0
tg --token $root_token checkpoint wait --timeout 30s capture.written $written | ignore

# Hold capture before descent, then remove temporary permissions and delegations.
tg --token $alice.token grant $bob.user.id process_node_output_objects $process | ignore
tg --token $root_token tag put retained $process
tg --token $root_token index --database
advance_time $local 2min
tg --token $root_token clean
tg --token $root_token index

# Bob can delegate the file subtree only if capture preserved the subtree permission.
let delegated = tg --token $bob.token grant $carol.user.id object_subtree $file | complete
success $delegated
tg --token $root_token checkpoint unwatch capture.written $written
