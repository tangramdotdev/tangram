use ../../util/test.nu *

# A process spawns its child on its runner even if the remote crashes while it looks for a cached process for the child.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	checkpoints: true,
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
			const file = await tg.file({ contents: "#!/bin/sh\nprintf hello > \"$TANGRAM_OUTPUT\"", executable: true });
			return tg.build(file);
		}
	',
}

# Hold the child on the runner and its cache lookup on the remote.
let run = checkpoint watch runner.process.run --url $runner.url
let lookup = checkpoint watch process.spawn.cached.local --url $remote.url --token $root_token
let config = mktemp
{ client: { request_retry: { max_retries: 16 } } } | to json | save --force $config
let build = job spawn {
	let job_id = job id
	with-env { TANGRAM_CONFIG: $config } { tg --url $local.url build --remote $path | complete } | job send --tag $job_id 0
}
checkpoint pass $run | ignore
checkpoint wait $lookup | ignore
checkpoint wait $run --after 0 | ignore

# Crash the remote during the lookup, restart it, and let the child run.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid "the remote should exit"
let remote = server start $remote
checkpoint unwatch $run

# The build completes with the child's output.
let output = job recv --tag $build --timeout 50sec
success $output "the build should complete after the remote loses the cache lookup"
let read = tg --url $local.url read ($output.stdout | str trim) | complete
success $read
assert equal $read.stdout hello
