use ../../util/test.nu *

# An acknowledged request to await indexing must survive its acknowledgment timeout without being replaced.
let local = server spawn --config {
	checkpoints: true,
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } }, request: { timeout: 0.05 } },
	roles: [api indexer],
	scheduler: { durable: true },
}
let receive_watch = tg checkpoint watch indexer.request.receive | from json | get watch
let wait_watch = tg checkpoint watch indexer.request.wait | from json | get watch
let url = $local.url
let request = job spawn {
	let id = job id
	let output = tg --url $url index | complete
	$output | job send --tag $id 0
}

tg checkpoint wait indexer.request.receive $receive_watch | ignore
tg checkpoint continue indexer.request.receive $receive_watch 0
tg checkpoint wait indexer.request.wait $wait_watch | ignore

# Let the acknowledged request time out twice, so that its loop completes a full pass after a timeout.
let timeout_watch = tg checkpoint watch control.request.timeout | from json | get watch
for hit in [0 1] {
	tg checkpoint wait control.request.timeout $timeout_watch | ignore
	tg checkpoint continue control.request.timeout $timeout_watch $hit
}
tg checkpoint unwatch control.request.timeout $timeout_watch
tg checkpoint unwatch indexer.request.wait $wait_watch

# Any replacement request would be held at the next receive checkpoint.
let output = job recv --tag $request --timeout 10sec
success $output "the original acknowledged request must finish"
tg checkpoint unwatch indexer.request.receive $receive_watch
