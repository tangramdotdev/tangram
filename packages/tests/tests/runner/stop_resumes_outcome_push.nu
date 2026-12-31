use ../../util/test.nu *

# A graceful stop of a runner does not wait for pending outcome pushes; instead, the runner persists them and resumes them after it starts again.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Compute the ID of the output file, and hold its store on the remote, so that the runner's push of the outcome is in flight.
let output = tg --url $local.url put 'tg.file("resumed after runner restart")' | referent node
let store = checkpoint watch sync.get.store.object --params { id: $output } --token $root_token --url $remote.url

# Build a process on the runner whose child, which the runner runs on the shortcut path, returns the file, and wait for it to finish.
let path = artifact {
	tangram.ts: '
		export default async () => await tg.build(child);
		export const child = () => tg.file("resumed after runner restart");
	',
}
let referent = tg --url $local.url build --remote --detach $path
let outcome = timeout 30s tg --url $local.url wait $referent | complete
success $outcome 'the build should finish'
let file = $outcome.stdout | from json | get output.value
checkpoint wait $store | ignore

# Stop the runner gracefully while the push is held. The stop finishes promptly without waiting for the push.
let stop = job spawn {
	let id = job id
	server stop $runner
	0 | job send --tag $id 0
}
let stopped = try {
	job recv --tag $stop --timeout 20sec | ignore
	true
} catch {
	false
}
assert $stopped 'the stop should finish without waiting for the outcome push'

# Reset the store watch before starting the runner again, so the resumed push is observed cleanly.
checkpoint unwatch $store
let resumed_store = checkpoint watch sync.get.store.object --params { id: $output } --token $root_token --url $remote.url

# Start the runner again. The persisted outcome push resumes and delivers the output to the remote.
let runner = server start $runner
checkpoint wait $resumed_store | ignore
checkpoint unwatch $resumed_store

let read = timeout 30s tg --url $local.url cat $file | complete
success $read 'the output should be readable from the remote after the runner resumes the push'
assert equal $read.stdout 'resumed after runner restart'
