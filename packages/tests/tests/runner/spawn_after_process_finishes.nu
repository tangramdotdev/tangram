use ../../util/test.nu *

# A spawn must succeed when its process finishes and its sandbox's boot ends before the spawn observes that the process started.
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
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}

# Hold the spawn's watch of the process's status, so that the spawn observes the sandbox ending first.
let status = checkpoint watch process.spawn.start.index --url $remote.url --token $root_token
let path = artifact { tangram.ts: 'export default () => 42' }
let build = job spawn {
	let job_id = job id
	let output = tg --url $local.url build --wait --remote $path | complete
	$output | job send --tag $job_id 0
}
checkpoint wait $status | ignore

let output = job recv --tag $build --timeout 30sec
success $output "the build must succeed when its process finishes before the spawn observes it"
assert equal $output.stdout "42\n"
checkpoint unwatch $status
