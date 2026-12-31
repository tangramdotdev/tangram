use ../../util/test.nu *

# The scheduler ends an accepted boot even if the runner dies before either side records it.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
wait_for_log $runner 'the runner is ready to accept work'

# Hold the scheduler's first write of a new sandbox, and hold the runner's first write after it accepts the boot.
let url = $remote.url
let persist = checkpoint watch scheduler.sandbox.persist --token $root_token --url $remote.url
let accepted = checkpoint watch scheduler.boot.offer.accepted --token $root_token --url $url
let connect = checkpoint watch sandbox.control.connect --token $root_token --url $url
let create = job spawn {
	let id = job id
	timeout 60s tg --url $url --token $root_token sandbox create | complete | job send --tag $id 0
}
let sandbox = checkpoint wait $persist | get params.sandbox
checkpoint wait $accepted | ignore
checkpoint unwatch $accepted
checkpoint wait $connect | ignore

# Kill the runner and delete it before either write reaches the index.
let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid "the runner must exit"
let index = checkpoint watch scheduler.runner.index --params { runner: $created.data.id } --token $root_token --url $url
let delete = job spawn {
	let id = job id
	timeout 60s tg --url $url --token $root_token runner delete $created.data.id | complete | job send --tag $id 0
}
checkpoint wait $index | ignore
checkpoint unwatch $index

# Let the scheduler record the boot after it has declared the runner dead.
checkpoint unwatch $persist
let output = job recv --tag $create --timeout 60sec
success $output "the create should finish"
success (job recv --tag $delete --timeout 60sec) "the runner should be deleted"
checkpoint unwatch $connect
tg --url $url --token $root_token index
assert equal (tg --url $url --token $root_token sandbox get $sandbox | from json | get status) destroyed
