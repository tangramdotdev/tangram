use ../../util/test.nu *

# A graceful shutdown refuses new connections but preserves the input, output, and outcome of an attached run, whether its process is local or on a remote.

let tangram = which tg | where type == external | get path | first
let remote = server spawn --name remote
for location in [local remote] {
	let local = server spawn --name $'($location)-process' --config {
		remotes: { default: { url: $remote.url } },
	}
	let directory = mktemp --directory
	let stdin = $directory | path join 'stdin'
	let stdout = $directory | path join 'stdout'
	let release = $directory | path join 'release'
	^mkfifo $stdin $release
	touch $stdout

	# Run a process that echoes two lines, and write only the first.
	job spawn {
		^bash -c 'exec 3> "$1"; echo first >&3; cat "$2" > /dev/null; echo second >&3' _ $stdin $release
	}
	let script = 'read -r line; echo "$line"; read -r line; echo "$line"; exit 7'
	let run = job spawn {
		let id = job id
		^bash -c 'exec "$1" --url "$2" run "--$3" --sandbox --executable /bin/sh -- -c "$4" < "$5" > "$6"' _ $tangram $local.url $location $script $stdin $stdout
		| complete
		| job send --tag $id 0
	}
	assert (wait_for_growth --timeout 30sec $stdout 0) 'the first line must be echoed'

	# Shut down the server gracefully while the process waits for the second line.
	let pid = server_pid $local.directory
	^kill -INT $pid
	wait_for_log $local 'stopped listening on'

	# A new connection must be refused.
	let output = timeout 30s tg --url $local.url health | complete
	failure $output 'a new connection must be refused'
	assert ($output.exit_code != 124) 'a new connection must be refused without waiting'

	# Write the second line. The run must finish as usual, and then the server must exit.
	'release' | save --append $release
	let output = job recv --tag $run --timeout 30sec
	assert equal $output.exit_code 7 'the run must exit with the code of the process'
	assert equal (open --raw $stdout) "first\nsecond\n" 'the output must be complete'
	wait_for_exit --timeout 30sec $pid 'the server must exit after the run finishes'
}
