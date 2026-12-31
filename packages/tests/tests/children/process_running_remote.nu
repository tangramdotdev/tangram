use ../../util/test.nu *

# The children of a process running on a remote runner are readable through the remote API server while its indexed children list is incomplete.

let root_token = random chars

# Spawn the remote with checkpoints enabled and create the runner.
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn the runner as a separate server so that the remote's runner state is empty.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.string },
}

# Create user credentials and spawn the local server.
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.build(a);
			await tg.build(b);
			await tg.build(c);
			return "parent";
		}
		export function a() { return "a"; }
		export function b() { return "b"; }
		export function c() { return "c"; }
	',
}

# Hold each runner finish before its state becomes available to the parent.
let finish_watch = (
	tg --url $runner.url checkpoint watch runner.process.finish
	| from json
	| get watch
)
let process = tg --url $local.url build --detach --remote $path | referent node

# Hold the first child's finish so that the parent keeps running while its indexed children list is incomplete.
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore

# A running process exposes its children only through the children stream.
let data = tg --url $local.url process get --raw $process | from json | get data
assert equal $data.status started
assert not ('children' in $data)

# Start a paginated stream that must receive the later children from the runner.
let response_watch = (
	tg --url $remote.url --token $root_token checkpoint watch process.control.response.publish --params '{"kind":"get_children"}'
	| from json
	| get watch
)
let stream_job = job spawn {
	let job_id = job id
	let output = tg --url $local.url process children --length 3 --no-timeout --size 1 $process | complete
	$output | job send --tag $job_id 0
}

# Let the stream read the first child and reach the current end of the list.
tg --url $remote.url --token $root_token checkpoint wait process.control.response.publish $response_watch | ignore
tg --url $remote.url --token $root_token checkpoint continue process.control.response.publish $response_watch 0
tg --url $remote.url --token $root_token checkpoint wait process.control.response.publish $response_watch | ignore
tg --url $remote.url --token $root_token checkpoint continue process.control.response.publish $response_watch 1
tg --url $remote.url --token $root_token checkpoint unwatch process.control.response.publish $response_watch

# Let the parent spawn the remaining children, holding each finish in turn.
tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 0
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore
tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 1
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore

# The stream must wake for each child and preserve their spawn order across pages.
let output = job recv --tag $stream_job --timeout 30sec
success $output "the children stream should receive all running remote children"
let children = $output.stdout | from json
let listed = $children | each { get id }
assert equal ($listed | length) 3 "the stream should receive every child"

# Snapshot pagination and end-relative positions must also be served by the runner.
let middle = tg --url $local.url process children --length 1 --position 1 $process | from json
let middle = $middle | first | get id
assert equal $middle $listed.1 "the middle child should be readable by position"
let tail = tg --url $local.url process children --position=end.-2 --size 1 $process | from json
let tail = $tail | each { get id }
assert equal $tail ($listed | skip 1) "the tail should be readable relative to the end"

# Release the remaining finishes and confirm the build completes.
tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 2
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore
tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 3
tg --url $runner.url checkpoint unwatch runner.process.finish $finish_watch
let output = tg --url $local.url wait $process | complete
success $output "the parent should finish after its finish checkpoint continues"

# The listed children are in spawn order.
let outputs = $listed | each { |child| tg --url $local.url wait $child | from json | get output }
assert equal $outputs [a b c] "the stream should preserve the child spawn order"
