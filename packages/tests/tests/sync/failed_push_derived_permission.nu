use ../../util/test.nu *

# A process cannot read an argument whose only permission depends on a failed push.
let root_token = random chars

# Spawn a scheduler with checkpoints enabled and no local runner.
let store = { object_max_batch: 1 }
let remote = server spawn --cloud --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	sync: {
		get: { store: { scylla: $store } },
		service: { request_ack_timeout: 0.2, retry: { max_retries: 2 } },
	},
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn a separate runner.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.string },
}

# Create a user and a local server that routes runs through the scheduler.
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# The process waits for a child before it reads its argument.
let blob = tg --url $local.url put 'tg.blob("argument")' | referent node
let path = artifact {
	tangram.ts: '
		export default async function (blob: tg.Blob) {
			await tg.run`true`.sandbox();
			return await blob.text;
		}
	',
}

# Push the module first, so that the push of the command only sends the argument's contents.
let module = tg --url $local.url checkin $path | referent node
tg --url $local.url push $module
tg --url $remote.url --token $root_token index --database

# Hold the argument's contents, so that the process starts while the push of its command is in progress.
let params = { id: $blob }
let input = checkpoint watch sync.get.input.object --url $remote.url --token $root_token --params $params
let run = checkpoint watch runner.process.run --url $runner.url
let output = tg --url $local.url process spawn --cached=false --sandbox --no-tty --remote --user $alice.user.id $path --arg-value $blob | complete
success $output 'the spawn should return while the push of the command is held'
let process = $output.stdout | str trim
checkpoint wait $input | ignore
checkpoint pass $run | ignore
checkpoint wait $run | ignore

# Fail the push while the process waits for its child.
let stopped = checkpoint watch sync.service.stopped --url $remote.url --token $root_token
tg --url $remote.url --token $root_token checkpoint watch --panic sync.get.store.object --params ($params | to json --raw) | ignore
checkpoint unwatch $input
checkpoint wait $stopped | ignore
checkpoint unwatch $stopped

# Let the process read the missing argument.
checkpoint unwatch $run
let output = tg --url $remote.url --token $alice.token process wait $process | from json
let error = tg --url $remote.url --token $root_token get --blobs --depth=inf $output.error
assert ($error | str contains 'failed to load the object') $error
assert (not ($error | str contains 'sync')) $error
