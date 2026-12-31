use ../../util/test.nu *

# Index writes beyond the index queue's capacity overflow to the cache's index queue, and a burst of puts larger than the capacity is fully indexed.

let server = server spawn --config {
	checkpoints: true,
	indexer: {
		index_queue: { default: { capacity: 2, write_concurrency: 1 }, priority: { capacity: 2, write_concurrency: 1 } },
	},
}

# Hold the first put's index writes in the write task, so that the later puts' writes fill the index queue's capacity and overflow.
let write = checkpoint watch index.write
let first = tg put 'tg.file("0")' | referent node
checkpoint wait $write | ignore
let ids = 1..20 | each { |index| tg put ('tg.file("' + ($index | into string) + '")') | referent node }

# Every object is indexed once the write task continues.
checkpoint unwatch $write
tg index
for id in ([$first] | append $ids) {
	let metadata = tg object metadata $id | from json
	assert ($metadata.node.size > 0) 'the object should be indexed'
}
