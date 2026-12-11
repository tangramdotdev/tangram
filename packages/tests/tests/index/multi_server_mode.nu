use ../../util/test.nu *

# Indexing uses the index queue when the server is in multi-server mode.

let local = server spawn --config {
	database: {
		kind: 'sqlite',
		path: 'database.sqlite3',
	},
	indexer: {
		archive_queue: { durable: true, sequence_reservation_size: 2 },
		enqueue: { request_size: 64 },
		id: 'idx_0000000000000000000000000000',
		index_queue: { durable: true, sequence_reservation_size: 2 },
	},
	object: {
		queue_checkpoint_interval: 0.01,
	},
	scheduler: { durable: true },
}
let group = tg --url $local.url group create project | from json
tg --url $local.url index --database
let indexed = tg --url $local.url group get project | from json
assert equal $indexed.id $group.id
let path = artifact {
	tangram.ts: '
		export default function () { return "hello"; }
	'
}
let id = checkin push $local $path

tg --url $local.url index
let metadata = tg --url $local.url object metadata $id | from json
assert ($metadata.subtree.count > 0)
