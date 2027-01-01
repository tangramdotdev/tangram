use ../../util/test.nu *

# A stop that arrives while the scheduler has offered the boot to a runner, and the runner has not answered the offer yet, waits for the answer, because a stop never rides with an offer, and stops the sandbox once the runner holds it.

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
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}

# Hold the runner before it accepts the sandbox, so that the scheduler has offered the boot and has no response.
let create = checkpoint watch runner.control.offer_boot --url $runner.url
let sandbox = tg --url $remote.url --token $root_token sandbox create | referent node
checkpoint wait $create | ignore

# Stop the sandbox, and wait for the scheduler to respond that it is not ready for the stop.
let not_ready = checkpoint watch sandbox.control.response.publish --params { kind: not_ready, sandbox: $sandbox } --token $root_token --url $remote.url
let url = $remote.url
let stop = job spawn {
	let id = job id
	timeout 30s tg --url $url --token $root_token sandbox stop --wait $sandbox | complete | job send --tag $id 0
}
checkpoint wait $not_ready | ignore
checkpoint unwatch $not_ready

# Let the runner accept the sandbox. The stop reaches the runner once the sandbox connects.
checkpoint unwatch $create
let output = job recv --tag $stop --timeout 30sec
success $output "the stop should succeed after the runner accepts the sandbox"
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) stopped "the sandbox should be stopped"
