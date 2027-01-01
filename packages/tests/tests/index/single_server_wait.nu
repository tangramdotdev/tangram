use ../../util/test.nu *

# The memory messenger must keep an acknowledged request alive past its acknowledgment timeout.
let local = server spawn --config {
	checkpoints: true,
	indexer: { request: { timeout: 0.05 } },
}
let url = $local.url

# Start a sandbox, which waits for the server's runner to connect, so that the waits for indexing at startup are done.
tg --url $url sandbox create --wait | ignore
tg --url $url index

let receive_watch = tg --url $url checkpoint watch indexer.request.receive | from json | get watch
let wait_watch = tg --url $url checkpoint watch indexer.request.wait | from json | get watch
let request = job spawn {
	let id = job id
	let output = tg --url $url index | complete
	$output | job send --tag $id 0
}

tg --url $url checkpoint wait indexer.request.receive $receive_watch | ignore
tg --url $url checkpoint continue indexer.request.receive $receive_watch 0
tg --url $url checkpoint wait indexer.request.wait $wait_watch | ignore

# The acknowledgment deadline is real time. Hold the original wait across two deadlines.
sleep 150ms
tg --url $url checkpoint unwatch indexer.request.wait $wait_watch

# Any replacement request would be held at the next receive checkpoint.
let output = job recv --tag $request --timeout 10sec
success $output "the original request through the memory messenger must finish"
tg --url $url checkpoint unwatch indexer.request.receive $receive_watch
