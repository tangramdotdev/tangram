use ../../util/test.nu *

# A sandbox that a scheduler accepted survives the scheduler's restart, so that it starts once a runner has capacity.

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

# Kill the scheduler and restart it with the same ID.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
let remote = server start $remote

# The queued sandbox starts once the capacity is released.
tg --url $remote.url --token $root_token sandbox destroy --wait $started
let output = timeout 30s tg --url $remote.url --token $root_token sandbox status --until started $queued | complete
success $output 'the queued sandbox should start'
let statuses = $output.stdout | from json | get status
assert equal ($statuses | last) 'started'
assert equal ($statuses | drop | uniq | where $it != 'starting') [] 'the queued sandbox should only be starting before it starts'
