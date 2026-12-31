use ../../util/test.nu *

# A separately written grant for a nested object remains durable when indexing is interrupted.

let directory = mktemp -d
let root_token = random chars
let config = {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, id: 'idx_0000000000000000000000000000', index_queue: { default: { durable: true }, priority: { durable: true } } },
	scheduler: { durable: true },
}
let local_producer = server spawn --name local-producer --directory $directory --config $config
let watch = tg --url $local_producer.url --token $root_token checkpoint watch index.write | from json | get watch

let nested_id = tg --url $local_producer.url --token $root_token put 'tg.directory({ "a.txt": tg.file("aaa"), "b.txt": tg.file("bbb") })' | referent node
let directory_id = tg --url $local_producer.url --token $root_token put ('tg.directory({ "sub": ' + $nested_id + ' })') | referent node
tg --url $local_producer.url --token $root_token grant public object_subtree $nested_id | ignore
tg --url $local_producer.url --token $root_token checkpoint wait index.write $watch | ignore

let pid = server_pid $local_producer.directory
kill --signal 9 $pid
wait_for_exit $pid

let indexer = server start $local_producer
tg --url $indexer.url --token $root_token index --database
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $indexer.url } } },
}

let output = tg --url $local.url --no-quiet pull $nested_id | complete
success $output "An anonymous client should pull the public nested directory after interrupted indexing."
