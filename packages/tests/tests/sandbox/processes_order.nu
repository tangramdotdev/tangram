use ../../util/test.nu *

# Arrival order, rather than ID order, defines positions and survives final indexing.
let local = server spawn --name local --config {
	checkpoints: true,
	runner: { sandbox_state_ttl: 60 },
}
let sandbox = tg sandbox create | referent node
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let path = artifact { tangram.ts: 'export default () => "done";' }
let watch = tg checkpoint watch runner.process.state.insert | from json | get watch
let first = job spawn {
	let job_id = job id
	let process = tg spawn $'--sandbox=($sandbox)' $path | referent node
	$process | job send --tag $job_id 0
}
tg checkpoint wait --timeout 10s runner.process.state.insert $watch | ignore
let second = job spawn {
	let job_id = job id
	let process = tg spawn $'--sandbox=($sandbox)' $path | referent node
	$process | job send --tag $job_id 0
}
tg checkpoint wait --timeout 10s runner.process.state.insert $watch --after 0 | ignore
tg checkpoint continue runner.process.state.insert $watch 1
let second = job recv --tag $second --timeout 10sec
let reader = job spawn {
	let job_id = job id
	tg sandbox processes --raw --no-timeout --size 1 --length 2 $sandbox
	| lines | each { from json | job send --tag $job_id 0 } | ignore
}
assert equal (job recv --tag $reader --timeout 10sec) { data: [$second], position: 0 }
tg checkpoint continue runner.process.state.insert $watch 0
let first = job recv --tag $first --timeout 10sec
assert equal (job recv --tag $reader --timeout 10sec) { data: [$first], position: 1 }
tg checkpoint unwatch runner.process.state.insert $watch
tg wait $first | ignore
tg index
tg wait $second | ignore
tg index
tg sandbox destroy $sandbox
tg sandbox wait $sandbox | ignore
tg index
let output = http get --raw --headers { Accept: 'text/event-stream' } --max-time 10sec --unix-socket $socket $'http://localhost/sandboxes/($sandbox)/processes?size=1'
let chunks = $output | lines | where { $in starts-with 'data: ' } | each { str substring 6.. | from json }
assert equal ($chunks | get data | flatten) [$second $first]
assert equal ($chunks | get position) [0 1]

let raw = tg sandbox processes --raw --size 1 $sandbox | lines | each { from json }
assert equal $raw $chunks
assert equal (tg sandbox processes --json $sandbox | from json) [{id: $second} {id: $first}]
assert equal (tg sandbox processes --columns id --length 1 $sandbox | from json) [{id: $second}]
