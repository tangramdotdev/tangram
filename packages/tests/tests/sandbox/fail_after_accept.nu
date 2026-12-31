use ../../util/test.nu *

# A boot that fails right after its runner accepts it, before the scheduler receives the runner's yes and records the handoff, ends.

if $nu.os-info.name != 'linux' { skip_test 'this test requires linux' }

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
	runner: { backend: { kind: bubblewrap, path: "/nonexistent/bwrap" }, id: $created.data.id, remote: "default", sandbox_pool_size: 0, token: $created.token.string },
}
let url = $remote.url

# Hold the runner after it accepts the boot and before it sends its yes.
let accepted = checkpoint watch runner.control.offer_boot.accepted --url $runner.url

# Create a sandbox whose creation fails on the runner.
let job = job spawn {
	let id = job id
	timeout 60s tg --url $url --token $root_token sandbox create | complete | job send --tag $id 0
}
let hit = checkpoint wait $accepted
let sandbox = $hit.params.sandbox

# The sandbox is destroyed with the creation error while the runner's yes is held.
success (timeout 30s tg --url $url --token $root_token sandbox status --until destroyed $sandbox | complete) "the sandbox should be destroyed while the yes is held"
let data = tg --url $url --token $root_token sandbox get $sandbox | from json
assert equal $data.status destroyed
assert equal $data.error.message "the sandbox process exited" "the sandbox should record the creation error"

# Let the runner send its yes, and the create returns the sandbox.
checkpoint unwatch $accepted
let output = job recv --tag $job --timeout 60sec
success $output "the create should return the sandbox"
