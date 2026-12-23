use ../../util/test.nu *

# A put whose index writes exceed NATS's default message limit is enqueued in several requests and indexed.
let local = server spawn --cloud --config {
	indexer: { enqueue: { retry: { max_retries: 0 } } },
}

# Put a tree of 8,192 files with unique contents, so that the index writes for the put exceed one MiB.
let directories = 0..<8 | each { |d|
	let files = 0..<1_024 | each { |f| $'"($f)":' + 'tg.file("' + $'($d)_($f)' + '")' } | str join ','
	$'"($d)":' + 'tg.directory({' + $files + '})'
} | str join ','
let output = 'tg.directory({' + $directories + '})' | tg --url $local.url put | complete
success $output 'the large put must be enqueued within the NATS message limit'
let id = $output.stdout | referent node
tg --url $local.url index
let metadata = tg --url $local.url object metadata $id | from json
assert equal $metadata.subtree.count 16_393 'the large put must be indexed'
