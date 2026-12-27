use ../../util/test.nu *

# Queue signals during the spawn even if one of them is an interrupt.
let server = server spawn --config { checkpoints: true }
let tangram = which tg | where type == external | get path | first

for pair in [[USR1 USR1] [USR1 INT] [ALRM INT] [QUIT HUP] [USR2 TERM]] {
	let enqueued = checkpoint watch scheduler.sandbox.enqueued
	let delivery = checkpoint watch process.signal.runner
	let directory = mktemp -d
	let ready = $directory | path join ready
	^mkfifo $ready
	let pid_path = mktemp
	let script = '
		trap "first=yes" "$1"
		if [ "$1" != "$2" ]; then trap "second=yes" "$2"; fi
		echo ready > ready
		while [ -z "$first" ] || { [ "$1" != "$2" ] && [ -z "$second" ]; }; do :; done
		exit 7
	'
	let run = job spawn {
		let id = job id
		^bash -c 'echo "$$" > "$1"; exec "$2" run --sandbox --mount "$3:$3,rw" --cwd "$3" --executable /bin/sh -- -c "$4" _ "$5" "$6"' _ $pid_path $tangram $directory $script $pair.0 $pair.1
		| complete
		| job send --tag $id 0
	}
	checkpoint wait $enqueued | ignore

	# Send both signals during the spawn. Repeated signals of the same kind may coalesce.
	let pid = open --raw $pid_path | into int
	^kill -s $pair.0 $pid
	^kill -s $pair.1 $pid
	checkpoint unwatch $enqueued

	# Allow delivery only once the process has installed its handlers.
	let output = timeout 30s cat $ready | complete
	success $output 'the process should install its signal handlers'
	checkpoint unwatch $delivery
	let output = job recv --tag $run --timeout 30sec
	assert equal $output.exit_code 7 'the process should handle the signals and exit normally'
}
