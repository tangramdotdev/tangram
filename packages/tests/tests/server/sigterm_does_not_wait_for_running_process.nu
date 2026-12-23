use ../../util/test.nu *

# SIGTERM cancels a running process and records its outcome before exiting.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default async () => {
			console.log("started");
			await tg.sleep(60);
		};
	'
}

# Wait until the process is running, so that the server is signaled with work in flight.
let process = tg build --detach $path | referent node
success (timeout 30s tg log --no-timeout --length 8 $process | complete) "the process must start"

# Send SIGTERM to the server.
let pid = server_pid $local.directory
kill --signal 15 $pid

# The server must exit rather than wait for the process to finish.
wait_for_exit --timeout 20sec $pid "the server must exit without waiting for the running process"

let local = server start $local
let outcome = timeout 30s tg wait $process | from json
assert equal $outcome.exit 1
assert ($outcome.error? | is-not-empty)
