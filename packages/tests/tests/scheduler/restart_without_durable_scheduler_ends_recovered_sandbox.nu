use ../../util/test.nu *

# A scheduler that is not durable ends, when its server restarts, a queued sandbox whose index write the durable indexer queue recovered from the previous run.

let root_token = random chars
let local = server spawn --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token } },
	indexer: { queue: { durable: true } },
	scheduler: { durable: false, unplaceable_timeout: 3600 },
}

# Hold the index writes, and queue a sandbox that no runner can fit, so that its record is only in the queue when the server is killed.
let write = tg --token $root_token checkpoint watch index.write | from json | get watch
let sandbox = tg --token $root_token sandbox create --no-tokens --cpu 1000 | referent node
tg --token $root_token checkpoint wait --timeout 30s index.write $write | ignore

# Kill the server, and restart it.
let pid = server_pid $local.directory
kill --signal 9 $pid
wait_for_exit $pid
let local = server start $local

# The restarted server ended the queued sandbox.
tg --token $root_token index
let status = tg --token $root_token sandbox get $sandbox | from json | get data.status
assert ($status in [stopped destroyed]) $"the queued sandbox should be ended, but its status is ($status)"
