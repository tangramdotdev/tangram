use ../../util/test.nu *

# A durable indexer whose index queue overflowed to the cache processes its backlog after a crash, reading it from the cache.

let config = {
	advanced: { checkpoints: true },
	indexer: {
		archive_queue: { durable: true },
		id: 'idx_0000000000000000000000000000',
		index_queue: { capacity: 2, durable: true, write_concurrency: 1 },
	},
	scheduler: { durable: true },
}
let local = server spawn --name local --config $config

# Hold the first put's index writes in the write task, so that the later puts' writes fill the index queue's capacity and overflow.
let write = tg --url $local.url checkpoint watch index.write | from json | get watch
let first = tg --url $local.url put --no-tokens 'tg.file("0")' | referent node
tg --url $local.url checkpoint wait index.write $write | ignore
let ids = 1..20 | each { |index| tg --url $local.url put --no-tokens ('tg.file("' + ($index | into string) + '")') | referent node }

# Crash the server with the backlog, and restart it.
let pid = server_pid $local.directory
kill --signal 9 $pid
wait_for_exit $pid
let local = server start $local

# Every object is indexed from the backlog.
tg --url $local.url index
for id in ([$first] | append $ids) {
	let metadata = tg --url $local.url object metadata $id | from json
	assert ($metadata.node.size > 0) 'the object should be indexed after the restart'
}
