use ../../util/test.nu *

# Queued index writes survive an indexer crash and are processed on restart.

let directory = mktemp -d
let config = {
	checkpoints: true,
	indexer: {
		archive_queue: { durable: true },
		enqueue: { request_size: 64 },
		id: 'idx_0000000000000000000000000000',
		index_queue: { default: { durable: true }, priority: { durable: true } },
	},
	scheduler: { durable: true },
}
let local = server spawn --name local --directory $directory --config $config
let watch = tg --url $local.url checkpoint watch index.write | from json | get watch

let id = tg --url $local.url put 'tg.directory({ "a.txt": tg.file("aaa"), "b.txt": tg.file("bbb") })' | referent node
tg --url $local.url checkpoint wait index.write $watch | ignore

let pid = server_pid $local.directory
kill --signal 9 $pid
wait_for_exit $pid

let server = server start $local

tg --url $local.url index
let metadata = tg --url $local.url object metadata $id | from json
assert equal $metadata.subtree.count 5 "the object tree should be indexed after recovery"
