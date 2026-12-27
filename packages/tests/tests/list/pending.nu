use ../../util/test.nu *

# A pending name must displace the previous highest version on the first page.
let local = server spawn --config { checkpoints: true }
tg group create 1.0
tg index --database
for method in [list match] {
	let version = if $method == list { '1.1' } else { '1.2' }
	let queue = checkpoint watch indexer.database_index_queue.named_node
	tg group create $version
	checkpoint wait $queue | ignore

	# Let the write reach the index once the query is waiting for it.
	let wait = checkpoint watch index.wait.database_index_queue
	let request = job spawn {
		let id = job id
		let args = if $method == list { [list] } else { [match '^1'] }
		tg ...$args --local --reverse --limit 1 | complete | job send --tag $id 0
	}
	checkpoint wait $wait | ignore
	checkpoint unwatch $queue
	checkpoint unwatch $wait
	let output = job recv --tag $request --timeout 10sec
	success $output
	assert equal ($output.stdout | from json | get specifier) [$version]
}
