use ../../util/test.nu *

# A later batch can finish while the first batch is still waiting for remote puts.
let local = server spawn --config {
	checkpoints: true
	indexer: { request: { wait_concurrency: 2, wait_batch_size: 4 } }
}

def start [url: string] {
	job spawn {
		let id = job id
		tg --url $url index --no-updates | complete | job send --tag $id 0
	}
}

let watch = tg --url $local.url checkpoint watch indexer.request.wait | from json | get watch
let first = start $local.url
tg --url $local.url checkpoint wait --timeout 10s indexer.request.wait $watch | ignore
let second = start $local.url
tg --url $local.url checkpoint wait --timeout 10s indexer.request.wait $watch --after 0 | ignore
tg --url $local.url checkpoint continue indexer.request.wait $watch 1
success (job recv --tag $second --timeout 10sec)
tg --url $local.url checkpoint unwatch indexer.request.wait $watch
success (job recv --tag $first --timeout 10sec)
