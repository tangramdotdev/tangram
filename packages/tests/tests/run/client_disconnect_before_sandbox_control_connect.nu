use ../../util/test.nu *

# Disconnecting tg run before sandbox control connects cancels the process and destroys its sandbox.

let local = server spawn --config {
	advanced: {
		checkpoints: true,
	},
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.sleep(60);
		}
	',
}

let watch = (
	tg checkpoint watch sandbox.control.connect
	| from json
	| get watch
)
let pid_path = mktemp
let tangram = which tg | where type == external | get path | first
let run = job spawn {
	let job_id = job id
	let output = (
		^bash -c 'echo "$$" > "$1"; exec "$2" run --sandbox "$3"' _ $pid_path $tangram $path
		| complete
	)
	$output | job send --tag $job_id 0
}

# Wait for the run to reach sandbox control, which also means that the shell has written the run's process ID.
let hit = tg checkpoint wait sandbox.control.connect $watch 0 | from json
let sandbox = $hit.params.sandbox
let pid = open --raw $pid_path | str trim | into int

kill --signal 9 $pid
let output = job recv --tag $run --timeout 10sec
assert equal $output.exit_code (-9) "the tg process should be killed"

# Let the sandbox connect and verify that dropping the attach lease destroys it.
tg checkpoint continue sandbox.control.connect $watch 0
tg checkpoint unwatch sandbox.control.connect $watch
success (timeout 30s tg sandbox status --until destroyed $sandbox | complete) "the sandbox should be destroyed when tg run disconnects"
tg index
let state = tg sandbox get $sandbox | from json | get data
assert equal $state.status "destroyed" "the sandbox should be destroyed when tg run disconnects"
