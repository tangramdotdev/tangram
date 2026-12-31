use ../../util/test.nu *

# A build that waits on its process through an attach survives the remote crashing while the process runs.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Allow both clients to reconnect during the remote restart.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { client: { request_retry: { max_retries: 16 } }, entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { client: { request_retry: { max_retries: 16 } }, entries: { default: { token: $alice.token, url: $remote.url } } },
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			const file = await tg.file({ contents: "#!/bin/sh\nsleep 5\nprintf hello > \"$TANGRAM_OUTPUT\"", executable: true });
			return tg.build(file);
		}
	',
}

# Start the build and wait for its child to run.
let run_watch = tg --url $runner.url checkpoint watch runner.process.run | from json | get watch
let config = mktemp
{ client: { request_retry: { max_retries: 16 } } } | to json | save --force $config
let build = job spawn {
	let job_id = job id
	let output = with-env { TANGRAM_CONFIG: $config } { tg --url $local.url build --remote $path | complete }
	$output | job send --tag $job_id 0
}
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.run $run_watch | complete) "the parent should run"
tg --url $runner.url checkpoint continue runner.process.run $run_watch 0
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.run $run_watch | complete) "the child should run"
tg --url $runner.url checkpoint unwatch runner.process.run $run_watch

# Crash and restart the remote without removing its runners while the child runs.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid "the remote should exit"
let remote = server start $remote

# The build reconnects and completes with the child's output.
let output = job recv --tag $build --timeout 90sec
success $output "the build should complete after the remote crashes"
let read = tg --url $local.url read ($output.stdout | str trim) | complete
success $read
assert equal $read.stdout hello
