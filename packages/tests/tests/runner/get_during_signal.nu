use ../../util/test.nu *

# A runner must answer Get on the same process stream while a signal handler is blocked.
let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	control: { read_timeout: 60 },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true, runner_ttl: 3 },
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

# Spawn a long-running, non-cacheable process so that it is signalable and running on the runner.
let path = artifact {
	tangram.ts: 'export default async () => { console.log("ready"); await tg.sleep(120); };',
}
let spawned = tg --url $local.url spawn --remote --network --raw $path | from json
let process = $spawned.process
let log = timeout 30s tg --url $local.url process log --no-timeout --length 6 $process
assert equal $log ready

let held = checkpoint watch runner.process.control.signal.received --url $runner.url
let url = $local.url
let signal = job spawn {
	let id = job id
	timeout 20s tg --url $url signal --signal TERM $process | complete | job send --tag $id 0
}
checkpoint wait $held --timeout 10sec | ignore

let published = checkpoint watch process.control.response.published --params { kind: get, process: $process } --url $remote.url --token $root_token
let read = job spawn {
	let id = job id
	timeout 10s tg --url $url process get $process | complete | job send --tag $id 0
}
checkpoint pass $published --timeout 8sec | ignore
checkpoint unwatch $published
success (job recv --tag $read --timeout 10sec)
checkpoint unwatch $held
success (job recv --tag $signal --timeout 10sec)
