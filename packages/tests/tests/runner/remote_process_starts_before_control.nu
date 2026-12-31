use ../../util/test.nu *

# A remote runner starts an assigned process without waiting for process control to connect.

let root_token = random chars

# Spawn the remote and create the runner.
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn the runner with checkpoints enabled.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.string },
}

# Create user credentials and spawn the local server.
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Watch the process state, control connection, and start.
let control_watch = (
	tg --url $runner.url checkpoint watch runner.process.control.connect
	| from json
	| get watch
)
let start_watch = (
	tg --url $runner.url checkpoint watch runner.process.start
	| from json
	| get watch
)
let state_watch = (
	tg --url $runner.url checkpoint watch runner.process.state.inserted
	| from json
	| get watch
)

let path = artifact {
	tangram.ts: 'export default () => 42',
}
let build = job spawn {
	let job_id = job id
	let output = tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Hold process control before it connects. The assigned process must load its remote command and start.
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.state.inserted $state_watch | complete
success $output "the assigned process state should be stored before process control connects"
tg --url $runner.url checkpoint continue runner.process.state.inserted $state_watch 0
tg --url $runner.url checkpoint unwatch runner.process.state.inserted $state_watch

let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.control.connect $control_watch | complete
success $output "process control should reach the connection checkpoint"
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $start_watch | complete
success $output "the assigned process should start before process control connects"

tg --url $runner.url checkpoint continue runner.process.start $start_watch 0
tg --url $runner.url checkpoint unwatch runner.process.start $start_watch
tg --url $runner.url checkpoint continue runner.process.control.connect $control_watch 0
tg --url $runner.url checkpoint unwatch runner.process.control.connect $control_watch

let output = try { job recv --tag $build --timeout 30sec } catch { null }
if $output == null {
	error make { msg: "the build did not complete after process control connected" }
}
success $output "the build should complete after process control connects"
