use ../../util/test.nu *

# The scheduler can end an unanswered offer before the first write reaches the index.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
wait_for_log $runner 'the runner is ready to accept work'

# Hold the scheduler's first write of a new sandbox, and hold the runner once it receives the boot's offer.
let persist = checkpoint watch scheduler.sandbox.persist --token $root_token --url $remote.url
let offer = checkpoint watch runner.control.offer_boot --url $runner.url
let url = $remote.url
let create = job spawn {
	let id = job id
	timeout 60s tg --url $url --token $root_token sandbox create | complete | job send --tag $id 0
}
let sandbox = checkpoint wait $persist | get params.sandbox
checkpoint wait $offer | ignore

# Kill the runner before it answers, and delete it, so that the scheduler ends the boot of the unanswered offer.
let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid "the runner must exit"
success (timeout 60s tg --url $remote.url --token $root_token runner delete $created.data.id | complete) "the runner should be deleted"

# The sandbox stops while its creation is still pending and stays stopped after indexing.
success (timeout 30s tg --url $url --token $root_token sandbox status --until stopped $sandbox | complete) "the sandbox should be stopped"
checkpoint unwatch $persist
let output = job recv --tag $create --timeout 60sec
success $output "the create should finish"
tg --url $url --token $root_token index
assert equal (tg --url $url --token $root_token sandbox get $sandbox | from json | get status) stopped
