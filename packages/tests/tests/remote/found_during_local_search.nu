use ../../util/test.nu *

# A process or a sandbox that only a remote has is found there while the local server still searches for it.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	checkpoints: true,
	control: { read_timeout: 60 },
	remotes: { entries: { default: { url: $remote.url } } },
}

# Finish a process that is not cacheable, so that it accepts a signal, and start a sandbox on the remote.
let path = artifact {
	tangram.ts: 'export default () => "remote";'
}
let process = tg --url $remote.url run --network=true --detach --raw $path | from json | get process | referent node
tg --url $remote.url wait $process | ignore
let sandbox = tg --url $remote.url sandbox create --wait | str trim
tg --url $remote.url index

# Run an operation on the local server, let the reads of the pass without a search miss, and hold every later read, so that only the remote can answer whether or not the search reached its read before the remote answered.
def run_during_search [checkpoint: string, params: record, command: list<string>, --reads: int = 1] {
	let watch = checkpoint watch $checkpoint --params $params --url $local.url
	let url = $local.url
	let operation = job spawn {
		let id = job id
		timeout 10s tg --url $url ...$command | complete | job send --tag $id 0
	}
	checkpoint pass $watch | ignore
	for hit in 0..<($reads - 1) {
		checkpoint pass $watch --after $hit | ignore
	}
	let output = job recv --tag $operation --timeout 20sec
	checkpoint unwatch $watch
	success $output $'the remote should answer `($command | str join " ")` during the local search'

	$output.stdout
}

let params = { process: $process }
let output = run_during_search process.get.index $params [process status $process] | from json
assert equal $output.status [finished]
let output = run_during_search process.get.index $params [wait $process] | from json
assert equal $output.output remote
let output = run_during_search process.get.index $params [process children $process] | from json
assert equal $output []
run_during_search process.signal.index $params [signal $process] | ignore

# Get the process last, because the local server then stores it.
let output = run_during_search process.get.index $params [get $process] | from json
assert equal $output.output remote

let params = { sandbox: $sandbox }
let output = run_during_search --reads 2 sandbox.get.index $params [sandbox get $sandbox] | from json
assert equal $output.status started
let output = run_during_search sandbox.get.index $params [sandbox status $sandbox] | from json
assert equal $output.status [started]

# The remote answers for the sandbox's processes in less time than the local server waits for a holder.
let output = timeout 10s tg --url $local.url sandbox processes $sandbox | complete
success $output "the remote should answer without waiting for a local holder"
assert equal ($output.stdout | from json) []

run_during_search sandbox.destroy.index $params [sandbox destroy --wait $sandbox] | ignore
let output = tg --url $remote.url sandbox get $sandbox | from json
assert equal $output.status destroyed "the remote should destroy the sandbox"
