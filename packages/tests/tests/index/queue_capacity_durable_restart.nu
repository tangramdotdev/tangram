use ../../util/test.nu *

# Recover both durable queues after they overflow to the cache at overlapping sequences.

let config = {
	checkpoints: true,
	indexer: {
		archive_queue: { durable: true },
		id: 'idx_0000000000000000000000000000',
		index_queue: { default: { capacity: 2, durable: true, write_concurrency: 1 }, priority: { capacity: 2, durable: true, write_concurrency: 1 } },
	},
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let local = server spawn --name local --config $config

# Hold the first put's index writes in the write task, so that the later puts' writes fill the index queue's capacity and overflow.
let write = tg --url $local.url checkpoint watch index.write | from json | get watch
let first = tg --url $local.url put 'tg.file("0")' | referent node
tg --url $local.url checkpoint wait index.write $write | ignore
let ids = 1..20 | each { |index| tg --url $local.url put ('tg.file("' + ($index | into string) + '")') | referent node }

# Fill the priority queue with sandboxes that have no runner to start them.
let sandboxes = 1..5 | each { tg --url $local.url sandbox create | referent node }
tg --url $local.url checkpoint wait index.write $write --after 0 | ignore

# Crash the server with both backlogs, and restart it.
let pid = server_pid $local.directory
kill --signal 9 $pid
wait_for_exit $pid
let local = server start $local

# Both the files and the queued sandboxes survive the crash.
tg --url $local.url index
for id in ([$first] | append $ids) {
	let metadata = tg --url $local.url object metadata $id | from json
	assert ($metadata.node.size > 0) 'the object should be indexed after the restart'
}
for id in $sandboxes {
	assert equal (tg --url $local.url sandbox get $id | from json | get status) starting
}
