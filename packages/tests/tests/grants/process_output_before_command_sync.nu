use ../../util/test.nu *

# A remote runner can return a token-bearing output before its command sync completes.

let root_token = random chars

# Spawn the remote. It holds no runner role, so the build can only complete by way of the runner.
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}

# Create the runner and its token.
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

# Watch the command sync so it can be held.
let sync_watch = (
	tg --url $runner.url checkpoint watch runner.process.command.sync.started
	| from json
	| get watch
)

# Keep the output unavailable on the remote so the wait must confer sync authorization.
let output_watch = tg --url $runner.url checkpoint watch runner.process.outcome.sync.started | from json | get watch

# The child spawn takes the runner shortcut, so the runner must sync its command.
let path = artifact {
	tangram.ts: '
		export default () => {
			return tg.build(child);
		};

		export const child = () => {
			return tg.file("hello");
		};
	',
}
let build = job spawn {
	let job_id = job id
	let output = tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Hold the command sync.
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.command.sync.started $sync_watch | complete
success $output "the runner must sync the child command on the shortcut path"

# The runner-backed wait can return the output while the command sync is held.
let output = try { job recv --tag $build --timeout 30sec } catch { null }
if $output == null {
	error make { msg: "the build did not complete while the command sync was held" }
}
success $output "the build must return its output before the command sync completes"
let file = $output.stdout | str trim

# Release the command sync.
tg --url $runner.url checkpoint continue runner.process.command.sync.started $sync_watch 0
tg --url $runner.url checkpoint unwatch runner.process.command.sync.started $sync_watch
tg --url $runner.url checkpoint unwatch runner.process.outcome.sync.started $output_watch

# The returned referent must allow the user to read the output.
let read = tg --url $local.url cat $file | complete
success $read "the user must read the returned output"
assert equal $read.stdout 'hello'
