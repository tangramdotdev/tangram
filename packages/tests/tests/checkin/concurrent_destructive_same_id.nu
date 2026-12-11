use ../../util/test.nu *

# Two processes that output identical directories race to rename their outputs to the same checkout path. The loser must treat the existing destination as already checked out rather than failing.
#
# The destination is only made read-only after the rename, so the loser must be released while the destination is still writable. A rename that is not no-replace reports ENOTEMPTY there rather than the tolerated EEXIST, because the destination is a non-empty directory.

# A process's output is checked in destructively only when the runner terminated its sandbox, which only a linux backend can do.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let local = server spawn --config {
	advanced: {
		checkpoints: true,
	},
}

# Give the processes the host's programs on Linux, whose sandboxes do not have them otherwise.
let mounts = if $nu.os-info.name == 'linux' {
	[/usr /lib /lib64] | where { path exists } | each { |path| [--mount $'($path):($path),ro'] } | flatten
} else {
	[]
}

def run_background [mounts: list<string>, name: string] {
	job spawn {
		let job_id = job id
		let script = 'mkdir "$TANGRAM_OUTPUT" && printf hello > "$TANGRAM_OUTPUT/a.txt"'
		let output = tg run --no-tokens --sandbox ...$mounts --executable /bin/sh -- -c $script sh $name | complete
		$output | job send --tag $job_id 0
	}
}

let rename_watch = (
	tg checkpoint watch checkin.checkout.destructive.rename
	| from json
	| get watch
)
let renamed_watch = (
	tg checkpoint watch checkin.checkout.destructive.renamed
	| from json
	| get watch
)

let runs = [first second] | each { |name| run_background $mounts $name }

# Park both checkins before they rename their outputs.
tg checkpoint wait checkin.checkout.destructive.rename $rename_watch | ignore
tg checkpoint wait checkin.checkout.destructive.rename $rename_watch --after 0 | ignore

# Let the winner rename, then hold it before it makes the destination read-only.
tg checkpoint continue checkin.checkout.destructive.rename $rename_watch 0
tg checkpoint wait checkin.checkout.destructive.renamed $renamed_watch | ignore

# The loser renames while the destination is still writable.
tg checkpoint continue checkin.checkout.destructive.rename $rename_watch 1

tg checkpoint continue checkin.checkout.destructive.renamed $renamed_watch 0
tg checkpoint unwatch checkin.checkout.destructive.renamed $renamed_watch
tg checkpoint unwatch checkin.checkout.destructive.rename $rename_watch

let outputs = $runs | each { |run| job recv --tag $run --timeout 10sec }
for output in $outputs {
	success $output 'the losing destructive checkin should succeed'
}
let ids = $outputs | each { |output| $output.stdout | str trim }
assert equal ($ids | uniq | length) 1 'the processes should output the same artifact'
