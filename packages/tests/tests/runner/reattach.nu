use ../../util/test.nu *

# A shell holds an open file across two graceful restarts and exits while the runner is offline.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let local = server spawn --config { runner: { sandbox_pool_size: 0 } }
let directory = mktemp --directory
let ready = $directory | path join ready
let release = $directory | path join release
mkfifo $ready $release
"first\nsecond\n" | save ($directory | path join input)
let idle = tg sandbox create --wait --no-ttl | referent node
let sandbox = tg sandbox create --wait --no-ttl --mount $'($directory):/mnt,rw' | referent node
let script = '
	exec 3</mnt/input
	echo before
	read -r first <&3
	echo "$first" >/mnt/ready
	read -r line </mnt/release
	read -r second <&3
	echo "$line $second" >/mnt/ready
	read -r line </mnt/release
	echo "$line"
	exit 37
'
let process = tg spawn $'--sandbox=($sandbox)' --executable /bin/sh -- -ec $script | referent node
assert equal (timeout 30s cat $ready | str trim) first
rm ($directory | path join input)

# Reattach and run another command in the idle sandbox without a new start.
kill --signal 2 $local.pid
wait_for_exit --timeout 30sec $local.pid
let local = server start $local
let output = timeout 30s tg run $'--sandbox=($idle)' --executable /bin/sh -- -c 'echo idle'
assert equal ($output | str trim) idle
timeout 30s sh -c 'echo resumed > "$1"' _ $release
assert equal (timeout 30s cat $ready | str trim) 'resumed second'

# Write to the blocked shell while the runner is down, then collect its output and exit code.
kill --signal 2 $local.pid
wait_for_exit --timeout 30sec $local.pid
timeout 30s sh -c 'echo finished > "$1"' _ $release
let local = server start $local
let outcome = timeout 30s tg wait $process | from json
assert equal $outcome.exit 37
assert equal (tg log $process | lines) [before finished]
tg sandbox destroy --wait $sandbox
tg sandbox destroy --wait $idle
