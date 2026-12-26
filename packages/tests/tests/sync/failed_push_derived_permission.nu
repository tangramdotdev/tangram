use ../../util/test.nu *

# A process whose permission on its argument comes from a push that failed is told that the argument was not found, instead of waiting for the push.
let root_token = random chars

# Spawn a scheduler with checkpoints enabled and no local runner.
let store = { object_max_batch: 1 }
let remote = server spawn --cloud --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	sync: { get: { store: { lmdb: $store, memory: $store, scylla: $store } } },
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
let params = { id: $blob } | to json --raw
let input_watch = tg --url $remote.url --token $root_token checkpoint watch sync.get.input.object --params $params | from json | get watch
let run_watch = tg --url $runner.url checkpoint watch runner.process.run | from json | get watch
let output = tg --url $local.url process spawn --cached=false --sandbox --no-tty --remote --user $alice.user.id $path --arg-value $blob | complete
success $output 'the spawn should return while the push of the command is held'
let process = $output.stdout | str trim
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.get.input.object $input_watch | complete) "the push should reach the argument's contents"
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.run $run_watch | complete) 'the process should start'
tg --url $runner.url checkpoint continue runner.process.run $run_watch 0
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.run $run_watch | complete) 'the child should start'

# Fail the push while the process waits for its child.
let failure_watch = tg --url $remote.url --token $root_token checkpoint watch sync.service.finish | from json | get watch
tg --url $remote.url --token $root_token checkpoint watch --panic sync.get.store.object --params $params | ignore
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.input.object $input_watch
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.service.finish $failure_watch | complete) 'the push should fail'
tg --url $remote.url --token $root_token checkpoint unwatch sync.service.finish $failure_watch

# The process has no other permission on its argument, so it does not find it.
tg --url $runner.url checkpoint unwatch runner.process.run $run_watch
let output = tg --url $remote.url --token $alice.token process wait $process | from json
let error = tg --url $remote.url --token $root_token get --blobs --depth=inf $output.error
assert ($error | str contains 'failed to load the object') $error
assert (not ($error | str contains 'sync')) $error
