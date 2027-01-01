use ../../util/test.nu *

# A process in an existing sandbox can wait for its executable before the scheduler answers the spawn.
let root = random chars
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } },
	checkpoints: true,
	multi_server: true,
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let sandbox = tg --url $remote.url --token $alice.token sandbox create --wait --no-network | referent node
let path = artifact { tangram.ts: 'export default () => "hello"' }
let file = tg --url $local.url checkin ($path | path join tangram.ts) | str trim

# Hold the executable in transit and the scheduler's response to the spawn.
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root --params { id: $file }
let response = checkpoint watch scheduler.process.response --url $remote.url --token $root --params { sandbox: $sandbox }
let request = checkpoint watch sync.service.request.retain --url $remote.url --token $root --params { node: $file }
let run = job spawn {
	let job_id = job id
	timeout 40s tg --url $local.url run --remote $"--sandbox=($sandbox)" $path | complete | job send --tag $job_id 0
}
checkpoint wait $store | ignore
checkpoint wait $response | ignore

# Deliver the executable once the process asks for it.
checkpoint wait $request | ignore
checkpoint unwatch $request
checkpoint unwatch $store
checkpoint unwatch $response
let output = job recv --tag $run --timeout 50sec
success $output 'the process should wait for its executable to arrive'
assert equal ($output.stdout | from json) hello
tg --url $remote.url --token $alice.token sandbox destroy $sandbox
