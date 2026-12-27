use ../../util/test.nu *

# A signal after the process finishes terminates tg run while a reader that never reads blocks its output, whether or not the output ends with a newline.

let server = server spawn --config { checkpoints: true }
let tangram = which tg | where type == external | get path | first

for command in ['echo "$s"' 'printf %s "$s"'] {
	let directory = mktemp -d
	let fifo = $directory | path join 'fifo'
	^mkfifo $fifo

	# Run a process whose output overfills the pipe to a reader that never reads, but not the runner's buffer, so that the process can finish, and that logs that it wrote its output.
	let watch = tg checkpoint watch process.wait.attach | from json | get watch
	let pid_path = $directory | path join 'pid'
	let reader_path = $directory | path join 'reader'
	let script = $"s=output; for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14; do s=$s$s; done; for i in 1 2 3 4 5 6 7 8; do ($command); done; echo ready >&2; while true; do true; done"
	let run = job spawn {
		let id = job id
		^bash -c 'sleep 60 < "$1" > /dev/null 2>&1 & echo "$!" > "$2"; echo "$$" > "$3"; exec "$4" run --sandbox --stderr log --executable /bin/sh -- -c "$5" > "$1"' _ $fifo $reader_path $pid_path $tangram $script
		| complete
		| job send --tag $id 0
	}
	let hit = tg checkpoint wait process.wait.attach $watch | from json
	tg checkpoint continue process.wait.attach $watch 0
	tg checkpoint unwatch process.wait.attach $watch
	let process = $hit.params.process
	let output = timeout 30s tg log $process --streams stderr --length 6 | complete
	assert equal $output.stderr "ready\n" 'the process should write its output'

	# Terminate tg run, which forwards the signal, and wait for the process to finish.
	let pid = open --raw $pid_path | into int
	kill --signal 15 $pid
	let outcome = tg wait $process | from json
	assert equal $outcome.exit 143 'the process should be terminated by the forwarded signal'

	# Terminate tg run until it exits, because it forwards a signal that arrives before it learns that the process finished.
	mut result: any = null
	for _ in 0..300 {
		try { kill --signal 15 $pid }
		$result = try { job recv --tag $run --timeout 100ms } catch { null }
		if $result != null {
			break
		}
	}
	assert ($result != null) 'tg run should exit'
	assert ($result.exit_code in [-15 143]) 'tg run should be terminated by the signal or exit with the code of the process'
	kill (open --raw $reader_path | into int)
}
