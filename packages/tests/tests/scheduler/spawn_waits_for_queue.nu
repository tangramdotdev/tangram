use ../../util/test.nu *

# A process spawn without a parent waits for room in a full scheduler queue, then returns before the runner has capacity, and the process runs once the runner is free.

let local = server spawn --config {
	advanced: { checkpoints: true },
	runner: { cpus: 1, overcommit: { cpu: 1 } },
	scheduler: { queue_capacity: 1, default_cpu: 1, default_memory: 1_073_741_824 },
}
let started = tg sandbox create --wait --no-tokens --cpu 1 | referent node
let queued = tg sandbox create --no-tokens --cpu 1 | referent node
let path = artifact {
	tangram.ts: 'export default () => "hello";',
}

# Hold the scheduler's reply to the spawn while its queue is full.
let reply = checkpoint enable scheduler.response.publish
let spawn = job spawn {
	let id = job id
	tg build --detach --verbose $path | complete | job send --tag $id 0
}
checkpoint wait $reply | ignore

# Free room in the queue while the runner stays occupied, and let the spawn retry.
tg sandbox destroy --wait $queued
checkpoint disable $reply
let output = job recv --tag $spawn --timeout 30sec
success $output 'the spawn should succeed once the queue has room'
let process = $output.stdout | from json | get process

# Free the runner and check the process output.
tg sandbox destroy --wait $started
let output = timeout 30s tg wait $process | complete
success $output 'the process should run once the runner has capacity'
assert equal ($output.stdout | from json | get output) "hello"
