use ../../util/test.nu *

# A checked-in output allows completion and Finish before control returns.

let local = server spawn --config {
	advanced: { checkpoints: true },
	runner: {},
}

for checkpoint in [runner.process.control.connect process.control.header] {
	let control_watch = tg --url $local.url checkpoint enable $checkpoint | from json | get watch
	let stored_watch = tg --url $local.url checkpoint enable runner.process.output.stored | from json | get watch
	let finished_watch = tg --url $local.url checkpoint enable runner.process.finished | from json | get watch
	let sent_watch = tg --url $local.url checkpoint enable runner.process.control.finish.sent | from json | get watch
	let received_watch = tg --url $local.url checkpoint enable process.control.finish | from json | get watch

	# Exercise the artifact outcome without waiting for log writes on the held connection.
	let artifact = 'tg.file({ "contents": tg.blob("#!/bin/sh\nprintf \"%s\" \"$1\" > \"$TANGRAM_OUTPUT\""), "executable": true })'
	let file = tg --url $local.url put --no-tokens $artifact | referent node
	let build = job spawn {
		let job_id = job id
		let output = tg --url $local.url run --sandbox --no-tty --stdout null --stderr null $file --arg-string $checkpoint | complete
		$output | job send --tag $job_id 0
	}

	# Store the output while the connection or initial indexing is held.
	success (tg --url $local.url checkpoint wait --timeout 30s $checkpoint $control_watch | complete) "should reach $checkpoint"
	success (tg --url $local.url checkpoint wait --timeout 30s runner.process.output.stored $stored_watch | complete) "output collection should not wait for control"
	tg --url $local.url checkpoint disable runner.process.output.stored $stored_watch
	success (tg --url $local.url checkpoint wait --timeout 30s runner.process.finished $finished_watch | complete) "completion should not wait for the control connection or indexing"
	tg --url $local.url checkpoint disable runner.process.finished $finished_watch
	success (tg --url $local.url checkpoint wait --timeout 30s runner.process.control.finish.sent $sent_watch | complete) "Finish should be queued before control returns"
	tg --url $local.url checkpoint disable runner.process.control.finish.sent $sent_watch
	tg --url $local.url checkpoint disable $checkpoint $control_watch

	success (tg --url $local.url checkpoint wait --timeout 30s process.control.finish $received_watch | complete) "the runner should send Finish"
	tg --url $local.url checkpoint disable process.control.finish $received_watch
	let output = job recv --tag $build --timeout 30sec
	success $output "the build should complete after control is released"
	let file = $output.stdout | str trim
	assert equal (tg --url $local.url read $file) $checkpoint
}
