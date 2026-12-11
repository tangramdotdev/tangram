use ../../util/test.nu *

# An indexer whose queue is not durable does not apply the writes that a previous run overflowed to the cache, and indexes the writes of its own run.

let config = {
	advanced: { checkpoints: true },
	indexer: {
		index_writer: { concurrency: 1 },
		queue: { capacity: 2 },
	},
}
let local = server spawn --name local --config $config

# Hold the first put's index writes in the write task, so that the later puts' writes overflow to the cache.
let write = tg --url $local.url checkpoint watch index.write | from json | get watch
tg --url $local.url put --no-tokens 'tg.file("first")' | ignore
tg --url $local.url checkpoint wait index.write $write | ignore
let previous = 1..10 | each { |index| tg --url $local.url put --no-tokens ('tg.file("previous ' + ($index | into string) + '")') | referent node }

# Crash the server with the overflowed writes in the cache, and restart it.
let pid = server_pid $local.directory
kill --signal 9 $pid
wait_for_exit $pid
let local = server start $local

# Overflow the new run's writes to the cache at the same sequences.
let write = tg --url $local.url checkpoint watch index.write | from json | get watch
let first = tg --url $local.url put --no-tokens 'tg.file("first")' | referent node
tg --url $local.url checkpoint wait index.write $write | ignore
let current = 1..10 | each { |index| tg --url $local.url put --no-tokens ('tg.file("current ' + ($index | into string) + '")') | referent node }
tg --url $local.url checkpoint unwatch index.write $write
tg --url $local.url index

# The new run's writes are indexed, and the previous run's are not.
for id in ([$first] | append $current) {
	let metadata = tg --url $local.url object metadata $id | from json
	assert ($metadata.node.size > 0) 'the current run should index its writes'
}
for id in $previous {
	failure (tg --url $local.url object metadata $id | complete) 'the previous run must not index its overflowed writes'
}
