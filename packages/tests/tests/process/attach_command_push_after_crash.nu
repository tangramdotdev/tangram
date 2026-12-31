use ../../util/test.nu *

# An attach's command push whose connection breaks when the remote crashes retries and completes.
let root_token = random chars

# Spawn a scheduler with checkpoints enabled and no local runner.
let store = { object_max_batch: 1 }
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
	sync: { get: { store: { lmdb: $store, memory: $store, scylla: $store } } },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn a separate runner.
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.string },
}

# Create a user and a local server that routes runs through the scheduler.
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	checkpoints: true,
	remotes: {
		client: { request_retry: { max_retries: 0 } },
		entries: { default: { token: $alice.token, url: $remote.url } },
	},
}

# Store an executable command only on the local server.
let architecture = (^uname -m | str replace arm64 aarch64)
let operating_system = if $nu.os-info.name == 'macos' { 'darwin' } else { $nu.os-info.name }
let host = $"($architecture)-($operating_system)"
let contents = "#!/bin/sh\necho hello\n"
let blob_value = ['tg.blob(' ($contents | to json) ')'] | str join
let blob = tg --url $local.url put $blob_value | referent node
let file_value = ['tg.file({"contents":' $blob ',"executable":true})'] | str join
let file = tg --url $local.url put $file_value | referent node
let value = (
	['tg.command({"executable":{"artifact":' $file '},"host":' ($host | to json) '})']
	| str join
)
let command = tg --url $local.url put $value | referent node

# Hold the executable blob so that the command push is in progress when the remote restarts.
let store_watch = (
	tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $blob } | to json --raw)
	| from json
	| get watch
)
let push_watch = tg --url $local.url checkpoint watch process.attach.command.push.finished | from json | get watch
let run = job spawn {
	let job_id = job id
	let output = tg --url $local.url process spawn --cached=false --sandbox --no-tty --remote --user $alice.user.id $command | complete
	$output | job send --tag $job_id 0
}
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.get.store.object $store_watch | complete) "the command push should reach the executable blob"
let output = job recv --tag $run --timeout 30sec
success $output "spawn should return while the command push is blocked"

# Crash and restart the remote without removing its runners, so that the command push's connection breaks partway through its transfer.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid "the remote should exit"
let remote = server start $remote

# The retried push must complete.
let finished = tg --url $local.url checkpoint wait --timeout 60s process.attach.command.push.finished $push_watch | complete
tg --url $local.url checkpoint unwatch process.attach.command.push.finished $push_watch
success $finished "the command push should complete after the remote crashes"
