use ../../util/test.nu *

# A live reader following a running process whose log stays empty receives EOF when the process finishes.

let local = server spawn --config { advanced: { checkpoints: true } }
let finish_watch = tg checkpoint watch runner.process.finish | from json | get watch
let path = artifact { tangram.ts: 'export default function () {}' }
let id = tg build --no-tokens --detach $path | referent node
tg checkpoint wait --timeout 10s runner.process.finish $finish_watch | ignore
tg index

let wait_watch = tg checkpoint watch process.stdio.log.read.wait --params ({ process: $id } | to json --raw) | from json | get watch
let log_job = job spawn {
	let job_id = job id
	let output = timeout 10s tg log --no-timeout $id | complete
	$output | job send --tag $job_id 0
}
tg checkpoint wait --timeout 10s process.stdio.log.read.wait $wait_watch | ignore
tg checkpoint unwatch process.stdio.log.read.wait $wait_watch

tg checkpoint unwatch runner.process.finish $finish_watch
timeout 10s tg wait $id | ignore
let output = job recv --tag $log_job --timeout 10sec
success $output
assert equal $output.stdout ""
assert equal $output.stderr ""
let data = tg get --no-tokens $id | from json
assert equal $data.log? null
