use ../../util/test.nu *

# A process that runs in a sandbox claimed from the pool while the server cleans finishes successfully with its output.

let server = server spawn --config {
	advanced: { checkpoints: true },
	runner: { sandbox_pool_size: 1 },
}

# Create the FIFOs through which the process reports that it started and waits to continue.
let directory = mktemp -d
let started = $directory | path join started
let resume = $directory | path join resume
^mkfifo $started $resume

# Give the process the FIFOs through a mount on Linux, and at their host paths on macOS, where the sandbox can read the host's temporary directory and a sandbox with a mount is never claimed from the pool.
let mount_args = if $nu.os-info.name == 'linux' { [--mount $'($directory):/fifo'] } else { [] }
let fifo = if $nu.os-info.name == 'linux' { '/fifo' } else { $directory }

# Run a process in a new sandbox claimed from the pool, which writes a file in the sandbox's temporary directory before it reports that it started and reads the file after it resumes.
let take = checkpoint enable runner.sandbox.pool.take
let run = job spawn {
	let id = job id
	tg run --no-tokens --sandbox ...$mount_args --executable /bin/sh -- -c 'file="${TMPDIR:-/tmp}/file"; echo kept > "$file"; echo started > "$1/started"; read -r line < "$1/resume"; read -r contents < "$file"; echo "$line $contents"' sh $fifo | complete | job send --tag $id 0
}
checkpoint pass $take | ignore
checkpoint disable $take

# Wait for the process to start, clean while it runs, and then let it resume.
success (timeout 30s cat $started | complete) 'the process should start'
success (tg clean | complete) 'the clean should succeed'
^sh -c 'echo resumed > "$1"' sh $resume

# The process finishes successfully with its output.
let output = job recv --tag $run --timeout 60sec
success $output 'the process should succeed'
assert equal ($output.stdout | str trim) 'resumed kept'
