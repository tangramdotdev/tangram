use ../../util/test.nu *

# Spawn returns before the command transfer completes.
let root_token = random chars

# Spawn a scheduler with checkpoints enabled and no local runner.
let store = { object_max_batch: 1 }
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
	sync: { get: { store: { lmdb: $store, memory: $store, scylla: $store } } },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn a separate runner with checkpoints enabled.
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.token },

}

# Create a user and a local server that routes runs through the scheduler.
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $alice.token, url: $remote.url } },

}

# Store an executable command only on the local server.
let architecture = (^uname -m | str trim | str replace arm64 aarch64)
let operating_system = if $nu.os-info.name == 'macos' { 'darwin' } else { $nu.os-info.name }
let host = $"($architecture)-($operating_system)"
let contents = "#!/bin/sh\necho hello\n"
let blob_value = ['tg.blob(' ($contents | to json) ')'] | str join
let blob = tg --url $local.url put --no-tokens $blob_value | referent node
let file_value = ['tg.file({"contents":' $blob ',"executable":true})'] | str join
let file = tg --url $local.url put --no-tokens $file_value | referent node
let value = (
	['tg.command({"executable":{"artifact":' $file '},"host":' ($host | to json) '})']
	| str join
)
let command = (
	tg --url $local.url put --no-tokens $value | referent node
	| str trim
)

# Hold the executable blob so the scheduler receives the command before its full graph.
let store_watch = (
	tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $blob } | to json --raw)
	| from json
	| get watch
)
let state_watch = (
	tg --url $runner.url checkpoint watch runner.process.state.inserted
	| from json
	| get watch
)

# Hold execution to isolate spawn ordering from concurrent artifact checkout.
let run_watch = tg --url $runner.url checkpoint watch runner.process.run | from json | get watch
let push_watch = tg --url $local.url checkpoint watch process.attach.command.push.finished | from json | get watch

let run = job spawn {
	let job_id = job id
	let output = tg --url $local.url process spawn --no-tokens --cached=false --sandbox --no-tty --remote --user $alice.user.id $command | complete
	$output | job send --tag $job_id 0
}
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.get.store.object $store_watch | complete) "the command transfer should reach the executable blob"
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.state.inserted $state_watch | complete) "the process should be scheduled while the command transfer is blocked"
tg --url $runner.url checkpoint unwatch runner.process.state.inserted $state_watch
let output = job recv --tag $run --timeout 30sec
success $output "spawn should return while the command transfer is blocked"
let process = $output.stdout | referent node

# The client has exited, but the command transfer must continue in the background.
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $store_watch
success (tg --url $local.url checkpoint wait --timeout 30s process.attach.command.push.finished $push_watch | complete) "the command transfer should finish after the spawn client exits"
tg --url $local.url checkpoint unwatch process.attach.command.push.finished $push_watch
tg --url $runner.url checkpoint unwatch runner.process.run $run_watch
let output = tg --url $local.url process wait $process | from json
assert equal $output.exit 0
