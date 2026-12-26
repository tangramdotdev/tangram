use ../../util/test.nu *

# A checkin that joins a running checkin of the same root receives the diagnostics that were sent before it joined.

let local = server spawn --config {
	checkpoints: true,
}

let path = artifact {
	tangram.ts: 'export default (path: string) => import(path);'
}

def checkin_background [path: path] {
	job spawn {
		let job_id = job id
		let output = tg checkin $path | complete
		$output | job send --tag $job_id 0
	}
}

def receive_checkin [job: int] {
	let output = job recv --tag $job --timeout 10sec
	success $output
	let message = 'The argument to the import function must be a string literal.'
	let lines = $output.stderr | lines | where { |line| $line == $"error ($message)" }
	assert equal ($lines | length) 1 $output.stderr
}

let output_watch = (
	tg checkpoint watch checkin.progress.output
	| from json
	| get watch
)
let subscribe_watch = (
	tg checkpoint watch checkin.progress.subscribe
	| from json
	| get watch
)
let subscribed_watch = (
	tg checkpoint watch checkin.progress.subscribed
	| from json
	| get watch
)

# Hold the first checkin before it subscribes, and hold the shared task after it sends the diagnostics.
let first = checkin_background $path
tg checkpoint wait checkin.progress.subscribe $subscribe_watch | ignore
tg checkpoint wait checkin.progress.output $output_watch | ignore

# Join the running task with the second checkin.
let second = checkin_background $path
tg checkpoint wait checkin.progress.subscribe $subscribe_watch | ignore

# Subscribe both checkins after the diagnostics were sent.
for hit in 0..1 {
	tg checkpoint continue checkin.progress.subscribe $subscribe_watch $hit
	tg checkpoint wait checkin.progress.subscribed $subscribed_watch | ignore
	tg checkpoint continue checkin.progress.subscribed $subscribed_watch $hit
}

# Let the shared task output.
tg checkpoint continue checkin.progress.output $output_watch 0
tg checkpoint unwatch checkin.progress.output $output_watch
tg checkpoint unwatch checkin.progress.subscribe $subscribe_watch
tg checkpoint unwatch checkin.progress.subscribed $subscribed_watch

for checkin in [$first $second] {
	receive_checkin $checkin
}
