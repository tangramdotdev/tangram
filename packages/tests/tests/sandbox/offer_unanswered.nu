use ../../util/test.nu *

# A scheduler whose offer of a sandbox gets no answer from the runner sends the offer again until the runner answers, so the sandbox starts, a stop sent while the offer is unanswered completes, and the sandbox starts again.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true, offers: { timeout: 1 } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}

# Hold the runner before it answers the offer, so that the scheduler's wait for the answer times out.
let create = checkpoint watch runner.control.offer_boot --url $runner.url
let unanswered = checkpoint watch scheduler.boot.offer.unanswered --token $root_token --url $remote.url
let sandbox = tg --url $remote.url --token $root_token sandbox create | referent node
checkpoint wait $create | ignore

# Stop the sandbox while the offer is unanswered.
let url = $remote.url
let stop = job spawn {
	let id = job id
	timeout 30s tg --url $url --token $root_token sandbox stop --wait $sandbox | complete | job send --tag $id 0
}
checkpoint pass $unanswered | ignore
checkpoint unwatch $unanswered

# Let the runner answer. The stop completes once the runner holds the boot.
checkpoint unwatch $create
let output = job recv --tag $stop --timeout 30sec
success $output "the stop should succeed after the runner answers the offer"
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) stopped "the sandbox should be stopped"

# The sandbox starts again, because the scheduler no longer holds its first boot.
let output = timeout 30s tg --url $remote.url --token $root_token sandbox start --wait $sandbox | complete
success $output "the start should succeed"
let data = tg --url $remote.url --token $root_token sandbox get $sandbox | from json
assert equal $data.status started "the sandbox should be started"
assert equal $data.boot 1 "the sandbox should be at its second boot"
tg --url $remote.url --token $root_token sandbox destroy $sandbox
