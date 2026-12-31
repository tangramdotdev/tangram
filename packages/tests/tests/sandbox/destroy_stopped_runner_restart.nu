use ../../util/test.nu *

# A destroy of a stopped sandbox whose runner is down but not declared dead finishes once the runner connects again, because the sandbox's scheduler removes the directory through the runner and records the destruction.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}

let sandbox = tg --url $remote.url --token $root_token sandbox create --wait | referent node
tg --url $remote.url --token $root_token sandbox stop --wait $sandbox

# Kill the runner, and destroy the stopped sandbox while the scheduler still has the runner.
let runner_pid = server_pid $runner.directory
kill --signal 9 $runner_pid
wait_for_exit $runner_pid
success (tg --url $remote.url --token $root_token sandbox destroy $sandbox | complete) "the destroy should be recorded"
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) destroying

# Start the runner again. The sandbox is destroyed once the scheduler removes its directory through the runner.
let runner = server start $runner
success (timeout 30s tg --url $remote.url --token $root_token sandbox destroy --wait $sandbox | complete) "the destroy should finish once the runner connects again"
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) destroyed
