use ../../util/test.nu *

# A process that runs in a sandbox claimed from the pool while the server cleans finishes successfully with its output.

let server = server spawn --config {
	advanced: { checkpoints: true },
	runner: { sandbox_pool_size: 1 },
}

# Create the FIFOs that the client uses to forward the process's stdin and stdout.
let directory = mktemp -d
let started = $directory | path join started
let resume = $directory | path join resume
^mkfifo $started $resume

# Run a process in a sandbox claimed from the pool, which writes a file before it reports that it started and reads the file after it resumes.
let script = '
	file="${TMPDIR:-/tmp}/file"
	echo kept > "$file"
	echo started
	read -r line
	read -r contents < "$file"
	echo "$line $contents"
'
let take = checkpoint watch runner.sandbox.pool.take
let run = job spawn {
	let id = job id
	let output = ^bash -e -o pipefail -c '
		exec 3<>"$1"
		tg run --no-tokens --sandbox --stdin inherit --stdout inherit --stderr inherit --executable /bin/sh -- -ec "$3" <&3 | {
			read -r line
			printf "%s\n" "$line" > "$2"
			cat
		}
	' bash $resume $started $script | complete
	if $output.exit_code != 0 { print --stderr $output.stderr }
	$output | job send --tag $id 0
}
checkpoint pass $take | ignore
checkpoint unwatch $take

# Wait for the process to start, clean while it runs, and then let it resume.
let output = timeout 30s cat $started | complete
success $output 'the process should start'
assert equal $output.stdout "started\n"
success (tg clean | complete) 'the clean should succeed'
success (timeout 30s sh -c 'echo resumed > "$1"' sh $resume | complete) 'the process should resume'

# The process finishes successfully with its output.
let output = job recv --tag $run --timeout 30sec
success $output 'the process should succeed'
assert equal ($output.stdout | str trim) 'resumed kept'
