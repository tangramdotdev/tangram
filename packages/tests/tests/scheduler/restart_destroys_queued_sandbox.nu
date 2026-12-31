use ../../util/test.nu *

# A sandbox that is queued survives a restart of its scheduler, and can then be destroyed, while the started sandbox is untouched.

let root_token = random chars
let remote = server spawn --name remote --config {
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
		scheduler_ttl: 1,
		token: $created.token.string,
	},
}
let started = tg --url $remote.url --token $root_token sandbox create --wait --cpu 1 | referent node
let queued = tg --url $remote.url --token $root_token sandbox create --cpu 1 | referent node

# Kill the scheduler and restart it with the same ID.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
let remote = server start $remote

# Destroying the queued sandbox waits for the recovery and removes it, and nothing is placed twice.
tg --url $remote.url --token $root_token sandbox destroy --wait $queued
assert equal (tg --url $remote.url --token $root_token sandbox get $queued | from json | get status) destroyed
assert equal (tg --url $remote.url --token $root_token sandbox get $started | from json | get status) started
tg --url $remote.url --token $root_token sandbox destroy --wait $started
