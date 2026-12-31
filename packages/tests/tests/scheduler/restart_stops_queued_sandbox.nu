use ../../util/test.nu *

# A stop that a scheduler accepted for a queued sandbox survives the scheduler's restart, so that the sandbox is stopped once it starts.

let root_token = random chars
let config = {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 }, runner_ttl: 2, durable: true },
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

# Fill the runner, so that the next sandbox waits in the queue.
let started = tg --url $remote.url --token $root_token sandbox create --wait --cpu 1 | referent node
let queued = tg --url $remote.url --token $root_token sandbox create --cpu 1 | referent node
assert equal (tg --url $remote.url --token $root_token sandbox get $queued | from json | get status) starting

# Accept a stop of the queued sandbox.
success (tg --url $remote.url --token $root_token sandbox stop $queued | complete) "the stop should return on acceptance"

# Kill the scheduler and restart it with the same ID.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
let remote = server start $remote

# The queued sandbox is stopped once the capacity is released and it starts.
tg --url $remote.url --token $root_token sandbox destroy --wait $started
success (tg --url $remote.url --token $root_token sandbox stop --wait $queued | complete) "the sandbox should stop"
assert equal (tg --url $remote.url --token $root_token sandbox get $queued | from json | get status) stopped
