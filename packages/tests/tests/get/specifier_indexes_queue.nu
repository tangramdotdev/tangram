use ../../util/test.nu *

# Getting a specifier waits for a pending database index batch.

def stop [instance: record] {
	let pid = server_pid $instance.directory
	kill --signal 2 $pid
	wait_for_exit $pid
}

let directory = mktemp -d

# Commit a database mutation with the database index queue disabled, so that its batch stays pending.
let local_producer = server spawn --name local-producer --directory $directory --config {
	indexer: { database_index_queue: false }
}
let group = tg --url $local_producer.url group create project | from json
stop $local_producer

# A get by specifier asks the indexer to catch up before retrying the index.
let local_indexer = server spawn --name local-indexer --directory $directory
let output = tg --url $local_indexer.url get project | from json
assert equal $output.id $group.id
