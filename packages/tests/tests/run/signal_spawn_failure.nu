use ../../util/test.nu *

# A signal while tg run spawns a sandboxed process terminates tg run when the spawn then fails.

let server = server spawn --config { advanced: { checkpoints: true } }
let tangram = which tg | where type == external | get path | first

# Hold the spawn while its sandbox is being enqueued.
let enqueued = checkpoint enable scheduler.sandbox.enqueued
let pid_path = mktemp
let run = job spawn {
	let id = job id
	^bash -c 'echo "$$" > "$1"; exec "$2" run --sandbox --executable /bin/sh -- -c "while true; do :; done"' _ $pid_path $tangram
	| complete
	| job send --tag $id 0
}
checkpoint wait $enqueued | ignore

# Terminate tg run while the spawn is held, then terminate the server so the spawn fails.
let pid = open --raw $pid_path | str trim | into int
kill --signal 15 $pid
let server_pid = server_pid $server.directory
kill --signal 15 $server_pid
wait_for_exit --timeout 20sec $server_pid 'the server should exit'
let output = job recv --tag $run --timeout 30sec
assert equal $output.exit_code (-15) 'tg run should be terminated by the signal'
