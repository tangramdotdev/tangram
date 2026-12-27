use ../../util/test.nu *

# A wait that begins while a process is queued returns when the process finishes, even if the index still records the process as queued.

let local = server spawn --config { checkpoints: true }
let path = artifact { tangram.ts: 'export default () => "done";' }

# Hold the runner before it has the process, and hold the index once it has recorded the process as queued.
let insert = checkpoint watch runner.process.state.insert
let process = tg build --detach $path | referent node
checkpoint wait $insert | ignore
tg index
let write = checkpoint watch index.write

# Wait for the process while it is queued.
let subscribed = checkpoint watch process.wait.subscribed --params { process: $process }
let wait = job spawn {
	let id = job id
	timeout 30s tg wait $process | complete | job send --tag $id 0
}
checkpoint pass $subscribed | ignore
checkpoint unwatch $subscribed

# Let the process run and finish while the index is held.
checkpoint unwatch $insert
let output = job recv --tag $wait --timeout 40sec
success $output 'the wait should return before the index records that the process finished'
assert equal ($output.stdout | from json | get output) 'done'
checkpoint unwatch $write
