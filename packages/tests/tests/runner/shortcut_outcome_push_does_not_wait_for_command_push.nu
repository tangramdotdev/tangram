use ../../util/test.nu *

# A shortcut process pushes its outcome without waiting for its command push to complete.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let command_started = checkpoint watch runner.process.command.sync.started --url $runner.url
let command_finished = checkpoint watch runner.process.command.sync.finished --url $runner.url
let outcome_finished = checkpoint watch runner.process.outcome.sync.finished --url $runner.url

let path = artifact {
	tangram.ts: '
		export default () => tg.build(child);
		export const child = () => tg.file("outcome before command");
	',
}
let build = job spawn {
	let job_id = job id
	let output = tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Hold the shortcut child's command push.
checkpoint wait $command_started | ignore

# Both the shortcut child's and parent's outcome pushes must finish while the command push is still held.
checkpoint pass $outcome_finished | ignore
checkpoint pass $outcome_finished | ignore
checkpoint unwatch $outcome_finished

let result = job recv --tag $build --timeout 30sec
success $result 'the build should succeed while the command push is held'
let file = $result.stdout | str trim
let read = timeout 30s tg --url $local.url cat $file | complete
success $read 'the output should be readable while the command push is held'
assert equal $read.stdout 'outcome before command'

# Release the command push and verify it finishes too.
checkpoint unwatch $command_started
checkpoint pass $command_finished | ignore
checkpoint unwatch $command_finished
