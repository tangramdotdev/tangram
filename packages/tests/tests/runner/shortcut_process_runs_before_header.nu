use ../../util/test.nu *

# A shortcut child starts, stores its output, and sends Finish while the remote holds its control header.

let root_token = random chars

# Spawn the remote and create the runner.
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn the runner with checkpoints enabled.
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

let start_watch = tg --url $runner.url checkpoint watch runner.process.start | from json | get watch
let header_watch = tg --url $remote.url --token $root_token checkpoint watch process.control.header | from json | get watch
let path = artifact {
	tangram.ts: '
		export default async function () {
			const file = await tg.file({ contents: "#!/bin/sh\nprintf hello > \"$TANGRAM_OUTPUT\"", executable: true });
			return tg.build(file);
		}
	',
}
let build = job spawn {
	let job_id = job id
	let output = tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Release the scheduled parent's start and control header.
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $start_watch | complete) "the parent should start"
tg --url $runner.url checkpoint continue runner.process.start $start_watch 0
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s process.control.header $header_watch | complete) "the parent should receive its control header"
tg --url $remote.url --token $root_token checkpoint continue process.control.header $header_watch 0

# Wait for the child to start, and watch its output and Finish.
let started = tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $start_watch | from json
let child = $started.params.process
let params = { process: $child } | to json --raw
let stored_watch = tg --url $runner.url checkpoint watch runner.process.output.stored --params $params | from json | get watch
let sent_watch = tg --url $runner.url checkpoint watch runner.process.control.finish.sent --params $params | from json | get watch
tg --url $runner.url checkpoint unwatch runner.process.start $start_watch

# The remote holds the child's control header while the child stores its output and sends Finish.
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s process.control.header $header_watch | complete) "the remote should hold the child's control header"
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.output.stored $stored_watch | complete) "the child should store its output before its control header returns"
tg --url $runner.url checkpoint unwatch runner.process.output.stored $stored_watch
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.control.finish.sent $sent_watch | complete) "the child should send Finish before its control header returns"
tg --url $runner.url checkpoint unwatch runner.process.control.finish.sent $sent_watch
tg --url $remote.url --token $root_token checkpoint unwatch process.control.header $header_watch

# The build completes with the child's output.
let output = job recv --tag $build --timeout 30sec
success $output "the shortcut child should complete with its own output permissions"
let file = $output.stdout | str trim
let read = tg --url $local.url read $file | complete
success $read
assert equal $read.stdout hello
