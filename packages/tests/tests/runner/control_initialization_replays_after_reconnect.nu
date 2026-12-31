use ../../util/test.nu *

# A shortcut sandbox's connection and a shortcut process's connection replay initialization after a remote restart.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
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
	runner: {
		id: $created.data.id,
		remote: 'default',
		token: $created.token.string,
	},
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Hold sandbox creation and process start on the remote.
let sandbox_start_watch = tg --url $remote.url --token $root_token checkpoint watch sandbox.control.shortcut.received | from json | get watch
let process_start_watch = tg --url $remote.url --token $root_token checkpoint watch process.control.start.received | from json | get watch

let path = artifact {
	"example.tg.ts": '
		export default async () => tg.run(await tg.file({ contents: "#!/bin/sh\nprintf 42", executable: true })).sandbox(true);
	'
}
let spawned = tg --url $local.url build --remote --detach --raw --user $alice.user.id $"($path)/example.tg.ts" | from json
let process = $spawned.process | split row '?' | first

# The remote receives both requests and is held before indexing either.
let output = tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sandbox.control.shortcut.received $sandbox_start_watch | complete
success $output "the remote should receive the sandbox connection"
let output = tg --url $remote.url --token $root_token checkpoint wait --timeout 30s process.control.start.received $process_start_watch | complete
success $output "the remote should receive the process start"

# Crash the remote without gracefully removing its runners, then replay the unacknowledged initialization.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
let remote = server start $remote

let output = timeout 60s tg --url $local.url wait --remote $process | complete
success $output "the run should succeed after the starts replay"
let output = $output.stdout | from json
assert equal $output.exit 0 ($output | to json)
