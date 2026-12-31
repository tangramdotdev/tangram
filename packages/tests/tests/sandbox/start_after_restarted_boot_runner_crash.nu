use ../../util/test.nu *

# A sandbox that was stopped and started, and that was started when its runner was killed, starts again after the runner restarts.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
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
let url = $remote.url

# Stop and start a sandbox.
let sandbox = tg --url $url --token $root_token sandbox create --wait | referent node
tg --url $url --token $root_token sandbox stop --wait $sandbox
tg --url $url --token $root_token sandbox start --wait $sandbox

# Kill the runner, then start it again and wait for it to stop the sandbox.
let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid
let runner = server start $runner
success (timeout 30s tg --url $url --token $root_token sandbox status --until stopped $sandbox | complete) "the sandbox should stop"
tg --url $url --token $root_token sandbox stop --wait $sandbox

# The sandbox starts again.
let output = timeout 30s tg --url $url --token $root_token sandbox start --wait $sandbox | complete
success $output "the sandbox should start"
assert equal (tg --url $url --token $root_token sandbox get $sandbox | from json | get status) started "the sandbox should be started"
