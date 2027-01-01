use ../../util/test.nu *

# A destroy during an in-flight create waits for the attempt, and then tears down what the runner created.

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
wait_for_log $runner 'the runner is ready to accept work'

# Hold the sandbox's connection, so that its runner has not started to answer for it.
let connect = checkpoint watch sandbox.control.connect --token $root_token --url $remote.url
let sandbox = tg --url $remote.url --token $root_token sandbox create | referent node
checkpoint wait $connect | ignore

# The destroy returns without the connection, and the teardown finishes once the connection is released after the scheduler responds that it no longer holds the sandbox's boot.
let url = $remote.url
let response = checkpoint watch sandbox.control.response.publish --params { kind: not_holder, sandbox: $sandbox } --token $root_token --url $remote.url
let destroy = job spawn {
	let id = job id
	tg --url $url --token $root_token sandbox destroy --wait $sandbox | complete | job send --tag $id 0
}
checkpoint pass $response | ignore
checkpoint unwatch $response
checkpoint unwatch $connect
success (job recv --tag $destroy --timeout 30sec) "the destroy should finish"
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) destroyed
