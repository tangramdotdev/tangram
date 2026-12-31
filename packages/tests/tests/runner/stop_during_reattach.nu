use ../../util/test.nu *

# A stop during runner recovery cancels the processes left by the previous runner.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, id: 'idx_0000000000000000000000000000', index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { heartbeat_interval: 0.1, id: $created.data.id, remote: default, token: $created.token.string },
}

let args = [--url $remote.url --token $root_token]
let sandbox = tg ...$args sandbox create --wait --no-ttl | referent node
let process = tg ...$args spawn $'--sandbox=($sandbox)' --executable /bin/sh -- -c 'echo ready; kill -STOP $$' | referent node
success (timeout 15s tg ...$args log --length 6 --no-timeout $process | complete)
^kill -USR1 $runner.pid
wait_for_exit $runner.pid

# Delay the replacement's first connection until it receives SIGTERM.
let connect = checkpoint watch scheduler.runner.connect --url $remote.url --token $root_token
let runner = server start $runner
checkpoint wait $connect | ignore
let shutdown = checkpoint watch server.shutdown --url $runner.url
^kill -TERM $runner.pid
checkpoint wait $shutdown | ignore
checkpoint unwatch $shutdown
checkpoint unwatch $connect
wait_for_exit --timeout 15sec $runner.pid

# A later runner must not resume the canceled process.
server start $runner | ignore
let outcome = timeout 15s tg ...$args wait $process | from json
assert equal $outcome.exit 1
assert ($outcome.error? | is-not-empty)
assert equal (tg ...$args sandbox get $sandbox | from json | get status) stopped
