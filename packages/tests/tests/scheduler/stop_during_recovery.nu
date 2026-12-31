use ../../util/test.nu *

# Queue a new sandbox while the scheduler waits for a previous runner to report.

let root_token = random chars
let config = {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 }, runner_ttl: 300, durable: true },
}
let remote = server spawn --name remote --config $config
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: {
		capacity: { cpus: 1 },
		id: $created.data.id,
		overcommit: { cpu: 1 },
		remote: "default",
		scheduler_ttl: 1,
		token: $created.token.string,
	},
}

# Establish the runner registration and then take both services offline.
tg --url $remote.url --token $root_token sandbox create --wait --cpu 1 | ignore
^kill -KILL $remote.pid
wait_for_exit $remote.pid
^kill -KILL $runner.pid
wait_for_exit $runner.pid
let remote = server start $remote

# Submit new work and gracefully stop the scheduler before the runner reconnects.
let queued = timeout 10s tg --url $remote.url --token $root_token sandbox create --cpu 1 | referent node
assert equal (tg --url $remote.url --token $root_token sandbox get $queued | from json | get status) starting
^kill -TERM $remote.pid
wait_for_exit --timeout 10sec $remote.pid
let remote = server start $remote

# The new sandbox was canceled even though the previous runner has not reported.
assert equal (tg --url $remote.url --token $root_token sandbox get $queued | from json | get status) destroyed
