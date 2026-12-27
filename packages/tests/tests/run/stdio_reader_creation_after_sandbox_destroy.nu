use ../../util/test.nu *

# A process's piped stdout reaches the client when its stdout reader is created after the process finishes.

let local = server spawn --config {
	checkpoints: true,
}

let path = artifact {
	tangram.ts: '
		export default () => {
			console.log("hello from the sandbox");
		};
	',
}

let reader_watch = (
	tg checkpoint watch runner.process.control.reader.create --params '{"stream":"stdout"}'
	| from json
	| get watch
)
let exited_watch = (
	tg checkpoint watch runner.process.exited
	| from json
	| get watch
)

let run = job spawn {
	let job_id = job id
	let output = tg run --sandbox $path | complete
	$output | job send --tag $job_id 0
}

# Hold stdout reader creation while allowing the process to exit.
tg checkpoint wait runner.process.control.reader.create $reader_watch | ignore
let hit = tg checkpoint wait runner.process.exited $exited_watch | from json
tg checkpoint continue runner.process.exited $exited_watch 0
tg checkpoint unwatch runner.process.exited $exited_watch
assert equal (timeout 30s tg wait $hit.params.process | from json | get exit) 0

# Release the stdout reader creation after the process has finished.
tg checkpoint continue runner.process.control.reader.create $reader_watch 0
tg checkpoint unwatch runner.process.control.reader.create $reader_watch

let output = job recv --tag $run --timeout 10sec
success $output
assert ($output.stdout | str contains "hello from the sandbox")
