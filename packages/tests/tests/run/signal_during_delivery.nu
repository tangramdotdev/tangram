use ../../util/test.nu *

# A second interrupt terminates tg run even when the server has not delivered the first.
let server = server spawn --config { checkpoints: true }
let tangram = which tg | where type == external | get path | first
let delivery = checkpoint watch process.signal.runner
let directory = mktemp -d
let ready = $directory | path join ready
^mkfifo $ready
let pid_path = mktemp
let run = job spawn {
	let id = job id
	^bash -c 'echo "$$" > "$1"; exec "$2" run --sandbox --mount "$3:$3,rw" --cwd "$3" --executable /bin/sh -- -c "echo ready > ready; while true; do :; done"' _ $pid_path $tangram $directory
	| complete
	| job send --tag $id 0
}
let output = timeout 30s cat $ready | complete
success $output 'the process should start'

# Hold the first interrupt at the runner until the CLI exits.
let pid = open --raw $pid_path | into int
^kill -s INT $pid
checkpoint wait $delivery | ignore
^kill -s INT $pid
let output = job recv --tag $run --timeout 30sec
checkpoint unwatch $delivery
assert equal $output.exit_code (-2) 'the second interrupt should terminate tg run'
