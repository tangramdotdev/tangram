use ../../util/test.nu *

# Once the child exits, a signal terminates tg run even while its output checkin is blocked.
let local = server spawn --config { checkpoints: true }
let tangram = which tg | where type == external | get path | first
let path = artifact (file --executable '
	#!/bin/sh
	echo result > "$TANGRAM_OUTPUT"
')
let executable = tg checkin $path | referent node
let watch = checkpoint watch checkin.progress.output
let pid_path = mktemp
let run = job spawn {
	let id = job id
	^bash -c 'echo "$$" > "$1"; exec "$2" run "$3"' _ $pid_path $tangram $executable
	| complete
	| job send --tag $id 0
}
checkpoint wait $watch | ignore
kill --signal 15 (open --raw $pid_path | into int)
let output = job recv --tag $run --timeout 10sec
checkpoint unwatch $watch
assert ($output.exit_code in [-15 143])
assert equal $output.stderr ""
