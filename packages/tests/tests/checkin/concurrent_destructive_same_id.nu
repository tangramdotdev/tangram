use ../../util/test.nu *

# Two processes publish identical nonempty directories. The losing rename must handle EEXIST while the winner's directory is still writable, when a plain rename would report ENOTEMPTY.

# Only Linux backends can terminate the sandbox before checkin.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let local = server spawn --config { checkpoints: true }
let mounts = [/usr /lib /lib64] | where { path exists } | each { |path| [--mount $'($path):($path),ro'] } | flatten

def run_background [mounts: list<string>, name: string] {
	job spawn {
		let job_id = job id
		let script = 'mkdir "$TANGRAM_OUTPUT" && printf hello > "$TANGRAM_OUTPUT/a.txt"'

		# Disable the output pipes so the runner can terminate the sandbox before checkin.
		let output = tg run --sandbox --stdout null --stderr null ...$mounts --executable /bin/sh -- -c $script sh $name | complete
		$output | job send --tag $job_id 0
	}
}

let rename = checkpoint watch checkin.checkout.destructive.rename
let renamed = checkpoint watch checkin.checkout.destructive.renamed

# Park both checkins in a known order before either can publish the directory.
let winner = run_background $mounts first
let first = checkpoint wait $rename
let loser = run_background $mounts second
checkpoint wait $rename --after $first.hit | ignore

# Hold the winner after the rename until the loser has finished checking in.
checkpoint continue $rename $first.hit
checkpoint wait $renamed | ignore
checkpoint unwatch $rename
let loser = job recv --tag $loser --timeout 10sec
checkpoint unwatch $renamed
let winner = job recv --tag $winner --timeout 10sec

success $loser 'the losing destructive checkin should succeed'
success $winner 'the winning destructive checkin should succeed'
let id = $winner.stdout | referent node
assert ($id | str starts-with 'dir_') 'the winner should output a directory'
assert equal ($loser.stdout | referent node) $id 'the processes should output the same directory'
