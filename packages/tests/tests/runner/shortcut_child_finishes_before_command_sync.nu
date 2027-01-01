use ../../util/test.nu *

# A shortcut child must deliver its outcome while command sync is still held.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let root_token = random chars

# Spawn the remote and create the runner.
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn the runner with a sandbox pool, as deployed.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: {
		id: $created.data.id,
		remote: 'default',
		sandbox_pool_size: 8,
		token: $created.token.string,
	},
}

let dir = tg --url $remote.url --token $root_token put -k directory 'tg.directory({})' | referent node

# Hold command sync and the spawn response so the child finishes before the guest client can wait for it.
let sync_watch = (
	tg --url $runner.url checkpoint watch runner.process.command.sync.started
	| from json
	| get watch
)
let spawn_watch = (
	tg --url $runner.url checkpoint watch process.spawn.child.add
	| from json
	| get watch
)
let finished_watch = (
	tg --url $runner.url checkpoint watch runner.process.finished
	| from json
	| get watch
)

# Run a sandboxed parent that spawns a trivial child through the guest URL.
let run = job spawn {
	let job_id = job id
	let output = tg --url $remote.url --token $root_token run --sandbox --executable /bin/sh $dir -- -c '/opt/tangram/bin/tangram run --sandbox --executable /bin/sh "$0" -- -c "echo hello-from-child"' $dir | complete
	$output | job send --tag $job_id 0
}

# The child's command sync and spawn response are held while it runs to completion.
let output = tg --url $runner.url checkpoint wait --timeout 60s runner.process.command.sync.started $sync_watch | complete
success $output "the child should reach its command sync"
let output = tg --url $runner.url checkpoint wait --timeout 60s process.spawn.child.add $spawn_watch | complete
success $output "the child spawn should reach its response"
let output = tg --url $runner.url checkpoint wait --timeout 60s runner.process.finished $finished_watch | complete
success $output "the child should finish while command sync and the spawn response are held"
tg --url $runner.url checkpoint continue runner.process.finished $finished_watch 0

# Release the spawn response so the guest client can wait for the finished child.
tg --url $runner.url checkpoint continue process.spawn.child.add $spawn_watch 0
tg --url $runner.url checkpoint unwatch process.spawn.child.add $spawn_watch

# The parent finishes only after the child's outcome reaches the guest client.
let output = tg --url $runner.url checkpoint wait --timeout 60s runner.process.finished $finished_watch | complete
success $output "the parent should finish"
tg --url $runner.url checkpoint continue runner.process.finished $finished_watch 1
tg --url $runner.url checkpoint unwatch runner.process.finished $finished_watch

# Release the sync.
tg --url $runner.url checkpoint continue runner.process.command.sync.started $sync_watch 0
tg --url $runner.url checkpoint unwatch runner.process.command.sync.started $sync_watch

let output = try { job recv --tag $run --timeout 60sec } catch { null }
if $output == null {
	error make { msg: "the run did not complete" }
}
success $output "the child spawned from inside the sandbox should succeed while command sync is held"
assert ($output.stdout | str contains "hello-from-child") "the child output should reach the client"
