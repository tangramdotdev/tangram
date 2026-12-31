use ../../util/test.nu *

# A destroy of a placed sandbox whose runner is gone finishes when the runner expires.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 }, runner_ttl: 2, durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: {
		capacity: { cpus: 1 },
		id: $created.data.id,
		overcommit: { cpu: 1 },
		remote: "default",
		token: $created.token.string,
	},
}
wait_for_log $runner 'the runner is ready to accept work'

# Hold the sandbox's connection, then crash the runner and destroy the sandbox before its connection.
let connect = checkpoint watch sandbox.control.connect --token $root_token --url $remote.url
let sandbox = tg --url $remote.url --token $root_token sandbox create --cpu 1 | referent node
checkpoint wait $connect | ignore
let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid
checkpoint unwatch $connect
success (timeout 30s tg --url $remote.url --token $root_token sandbox destroy --wait $sandbox | complete) "the destroy should finish once the runner expires"
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) destroyed
