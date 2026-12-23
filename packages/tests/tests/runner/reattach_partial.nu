use ../../util/test.nu *

# Only the sandbox whose original lifetime expired during the update should stop.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let local = server spawn --config {
	scheduler: { runner_ttl: 30 }
	runner: { sandbox_pool_size: 0, resources: { max_duration: 12 } }
}
let first = tg sandbox create --wait --no-ttl | referent node

# The sandbox lifetime runs on the host clock, so stagger the two deadlines in real time.
sleep 7sec
let second = tg sandbox create --wait --no-ttl | referent node
kill --signal 2 $local.pid
wait_for_exit --timeout 30sec $local.pid

# The detached sandbox servers enforce their deadlines in real time while the runner is offline.
sleep 6sec
let local = server start $local
timeout 30s tg sandbox status $first --until stopped | ignore
let output = timeout 30s tg run $'--sandbox=($second)' --executable /bin/sh -- -c 'echo alive'
assert equal ($output | str trim) alive
tg sandbox destroy --wait $first
tg sandbox destroy --wait $second
