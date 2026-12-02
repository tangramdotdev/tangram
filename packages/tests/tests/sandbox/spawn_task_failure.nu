use ../../util/test.nu *

# A sandbox that a local spawn creates, whose runner task fails before its control stream records the end, is still destroyed through the scheduler.

let local = server spawn --config { advanced: { checkpoints: true } }

let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.sleep(60);
		}
	',
}

let output = tg spawn --no-tokens --verbose --wait --sandbox $path | from json
let process = $output.process
let sandbox = tg process get $process | from json | get sandbox

# Panic the runner's sandbox task during teardown so that the boot ends without its control stream recording the end.
tg checkpoint enable --panic runner.sandbox.capacity.release --params ({ sandbox: $sandbox } | to json)
tg sandbox destroy $sandbox

let output = timeout 10s tg sandbox wait $sandbox | complete
success $output
let outcome = $output.stdout | from json
assert equal $outcome.error.message "the sandbox task panicked" "waiting for the sandbox should return the error that caused the failure"

let data = tg sandbox get $sandbox | from json | get data
assert equal $data.status destroyed
let process_data = tg process get $process | from json
assert equal $process_data.status finished
