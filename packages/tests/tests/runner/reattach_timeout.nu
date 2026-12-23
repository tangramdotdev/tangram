use ../../util/test.nu *

# A detached sandbox stops once its runner has been absent for the entire ttl.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let vfs = if (fuse_io_uring_available) { { kind: fuse, io: io_uring } } else { false }
let local = server spawn --config { vfs: $vfs, scheduler: { runner_ttl: 1 }, runner: { sandbox_pool_size: 0, heartbeat_interval: 0.1 } }
let sandbox = tg sandbox create --wait --network --no-ttl | referent node
kill --signal 2 $local.pid
wait_for_exit --timeout 30sec $local.pid

# The disconnected sandbox server uses a real-time deadline independent of the runner's virtual clock.
sleep 2sec
let local = server start $local
timeout 30s tg sandbox status $sandbox --until stopped | ignore
tg sandbox start --wait $sandbox
assert equal (tg run $'--sandbox=($sandbox)' --executable /bin/sh -- -c 'echo restarted' | str trim) restarted
tg sandbox destroy --wait $sandbox
