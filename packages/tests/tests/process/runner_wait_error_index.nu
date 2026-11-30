use ../../util/test.nu *

# A runner wait returns when the process finishes, before the error object or finished process is indexed.

let root_token = random chars
let local = server spawn --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let finish_watch = tg --token $root_token checkpoint watch runner.process.finish | from json | get watch
let control_watch = tg --token $root_token checkpoint watch process.control.finish | from json | get watch
let path = artifact {
	tangram.ts: 'export default async () => { console.log("ready"); await tg.sleep(120); };',
}
let spawned = tg --token $root_token spawn --no-tokens --verbose $path | from json
let process = $spawned.process
timeout 30s tg --token $root_token process log --no-timeout --length 6 $process | ignore
tg --token $root_token grant $alice.user.id process_node_error_objects $process | ignore
tg --token $root_token grant $bob.user.id process_node $process | ignore
tg --token $root_token index --database

# Hold the error object's index batch before the runner stores the error.
let object_watch = tg --token $root_token checkpoint watch index.write --params '{"finished_process":false}' | from json | get watch
tg --token $root_token cancel $process $spawned.lease
tg --token $root_token checkpoint wait --timeout 10s runner.process.finish $finish_watch 0 | ignore

# Attach the wait before preparing the finished-process permissions.
let params = { process: $process } | to json --raw
let attach_watch = tg --token $root_token checkpoint watch process.wait.attach --params $params | from json | get watch
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let query = { lease: $spawned.lease } | url build-query
let wait_job = job spawn {
	let job_id = job id
	let output = http post --raw --max-time 30sec --unix-socket $socket --headers { Accept: 'text/event-stream', Authorization: $'Bearer ($bob.token)' } $'http://localhost/processes/($process)/wait?($query)' ''
	$output | job send --tag $job_id 0
}
tg --token $root_token checkpoint wait --timeout 10s process.wait.attach $attach_watch 0 | ignore
tg --token $root_token checkpoint unwatch process.wait.attach $attach_watch
let process_watch = tg --token $root_token checkpoint watch index.write --params '{"finished_process":true}' | from json | get watch
tg --token $root_token checkpoint unwatch runner.process.finish $finish_watch
tg --token $root_token checkpoint wait --timeout 10s index.write $object_watch 0 | ignore
let output = job recv --tag $wait_job --timeout 10sec
let output = $output | lines | window 2 | where {|pair| $pair.0 == 'event: outcome' } | last | get 1 | str substring 6.. | from json
assert equal $output.exit 1 "the runner wait must return before permission preparation completes"
tg --token $root_token checkpoint unwatch index.write $object_watch
tg --token $root_token checkpoint wait --timeout 10s index.write $process_watch 0 | ignore
assert (not ($output.error | str contains 'tokens')) "waiting must not mint error capabilities"
tg --token $root_token checkpoint wait --timeout 10s process.control.finish $control_watch 0 | ignore

# Authorization must wait for the finished-process batch.
let read_job = job spawn {
	let job_id = job id
	let output = tg --token $alice.token get $output.error | complete
	$output | job send --tag $job_id 0
}
let premature = try { job recv --tag $read_job --timeout 1sec } catch { null }
assert equal $premature null "error authorization must wait for the finished-process batch"
tg --token $root_token checkpoint unwatch index.write $process_watch
let read = job recv --tag $read_job --timeout 10sec
success $read "error authorization must succeed after indexing without waiting for the control finish handler"
assert ($read.stdout | str contains 'cancellation')
failure (tg --token $bob.token get $output.error | complete) "node permission must not grant access to the error"
tg --token $root_token checkpoint unwatch process.control.finish $control_watch
tg --token $root_token index
