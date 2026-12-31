use ../../util/test.nu *

# A start that is queued for a runner fails when the runner's heartbeat expires, and the sandbox remains stopped.

let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1 }, runner_ttl: 3, durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { capacity: { cpus: 1 }, id: $created.data.id, overcommit: { cpu: 1 }, remote: "default", token: $created.token.string },
}

# Stop one sandbox, then fill the runner with another, so that a start of the first waits in the queue.
let stopped = tg --url $remote.url --token $root_token sandbox create --cpu 1 | referent node
tg --url $remote.url --token $root_token sandbox stop --wait $stopped
let started = tg --url $remote.url --token $root_token sandbox create --cpu 1 | referent node
let enqueued = checkpoint watch scheduler.sandbox.enqueued --params { sandbox: $stopped } --token $root_token --url $remote.url
let start = job spawn {
	let job_id = job id
	tg --url $remote.url --token $root_token sandbox start --wait $stopped | complete | job send --tag $job_id 0
}
checkpoint pass $enqueued
checkpoint unwatch $enqueued

# Kill the runner and advance the remote's clock past the runner ttl so that the scheduler expires it.
let runner_pid = server_pid $runner.directory
kill --signal 9 $runner_pid
wait_for_exit $runner_pid
advance_time $remote 4sec

let output = job recv --tag $start --timeout 15sec
failure $output "the start should fail once the runner expires"
assert ($output.stderr | str contains "the sandbox's runner is unavailable")
assert equal (tg --url $remote.url --token $root_token sandbox get $stopped | from json | get status) stopped
