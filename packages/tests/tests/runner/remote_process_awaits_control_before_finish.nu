use ../../util/test.nu *

# Finish can be queued before the control response.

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

for checkpoint in [runner.process.control.connect process.control.header] {
	let receiver = if ($checkpoint | str starts-with 'process.') { $remote } else { $runner }
	let receiver_token = if ($checkpoint | str starts-with 'process.') { $root_token } else { '' }
	let control_watch = tg --url $receiver.url --token $receiver_token checkpoint watch $checkpoint | from json | get watch
	let stored_watch = tg --url $runner.url checkpoint watch runner.process.output.stored | from json | get watch
	let finished_watch = tg --url $runner.url checkpoint watch runner.process.finished | from json | get watch
	let sent_watch = tg --url $runner.url checkpoint watch runner.process.control.finish.sent | from json | get watch
	let received_watch = tg --url $remote.url --token $root_token checkpoint watch process.control.finish | from json | get watch

	# Exercise the artifact outcome without waiting for log writes on the held connection.
	let artifact = 'tg.file({ "contents": tg.blob("#!/bin/sh\nprintf \"%s\" \"$1\" > \"$TANGRAM_OUTPUT\""), "executable": true })'
	let file = tg --url $local.url put $artifact | referent node
	let build = job spawn {
		let job_id = job id
		let output = tg --url $local.url run --sandbox --no-tty --remote --stdout null --stderr null --arg-string $checkpoint $file | complete
		$output | job send --tag $job_id 0
	}

	# Store the output while the connection or initial indexing is held.
	success (tg --url $receiver.url --token $receiver_token checkpoint wait --timeout 30s $checkpoint $control_watch | complete) "should reach $checkpoint"
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.output.stored $stored_watch | complete) "output collection should not wait for control"
	tg --url $runner.url checkpoint unwatch runner.process.output.stored $stored_watch
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.finished $finished_watch | complete) "completion should not wait for the control connection or indexing"
	tg --url $runner.url checkpoint unwatch runner.process.finished $finished_watch
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.control.finish.sent $sent_watch | complete) "Finish must not wait for the control response"
	tg --url $receiver.url --token $receiver_token checkpoint unwatch $checkpoint $control_watch
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.control.finish.sent $sent_watch | complete) "Finish should remain queued"
	tg --url $runner.url checkpoint unwatch runner.process.control.finish.sent $sent_watch

	success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s process.control.finish $received_watch | complete) "the runner should send Finish"
	tg --url $remote.url --token $root_token checkpoint unwatch process.control.finish $received_watch
	let output = job recv --tag $build --timeout 30sec
	success $output "the build should complete after control is released"
	let file = $output.stdout | str trim
	assert equal (tg --url $local.url read $file) $checkpoint
}
