use ../../util/test.nu *

# Keep checkpoint requests available during shutdown while refusing ordinary requests.
let local = server spawn --config { advanced: { checkpoints: true }, client: { retry: { max_retries: 0 } } }
let sandbox = tg sandbox create --wait --no-ttl | referent node
let shutdown = checkpoint watch server.shutdown
let stopped = checkpoint watch runner.sandbox.stopped
^kill -TERM $local.pid
checkpoint wait $shutdown | ignore
checkpoint unwatch $shutdown

# The sandbox stop still waits for the test after the shutdown checkpoint is released.
checkpoint wait $stopped | ignore
let output = timeout 20s tg health | complete
failure $output
assert ($output.stderr | str contains 'the server is shutting down') $output.stderr
checkpoint unwatch $stopped
wait_for_exit $local.pid

let local = server start $local
assert equal (tg sandbox get $sandbox | from json | get status) stopped
