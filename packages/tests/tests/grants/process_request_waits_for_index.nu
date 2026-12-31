use ../../util/test.nu *

# A process starts before its index is ready, but its authenticated child spawn waits for the index.

let root_token = random chars

# Spawn the remote. It holds no runner role, so the build can only complete by way of the runner.
let remote = server spawn --name remote --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}

# Create the runner and its token.
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn the runner with checkpoints enabled.
let runner = server spawn --name runner --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.string },
}

# Create user credentials and spawn the local server.
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	verification: { permissions: { searches: { unnamed: true } } },
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Hold the process index and observe the process start.
let index_watch = (
	tg --url $runner.url checkpoint watch runner.process.index.started
	| from json
	| get watch
)
let start_watch = (
	tg --url $runner.url checkpoint watch runner.process.start
	| from json
	| get watch
)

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

# The process must start while its index is held.
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.index.started $index_watch | complete
success $output "the runner must start indexing the process"
let process = $output.stdout | from json | get params.process
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $start_watch | complete
success $output "the process must start before its index is ready"

# Authorized runner reads must not wait for either local indexing or remote control state.
let output = timeout 5s tg --url $runner.url process get --remote $process | complete
success $output "the runner must return process data before indexing completes"
assert equal ($output.stdout | from json | get status) started
let output = timeout 5s tg --url $runner.url process status --remote $process | complete
success $output "the runner must return process status before indexing completes"
assert equal ($output.stdout | from json | get status) [started]
let output = timeout 5s tg --url $runner.url process children --remote $process | complete
success $output "the runner must return process children before indexing completes"
assert equal ($output.stdout | from json) []

tg --url $runner.url checkpoint continue runner.process.start $start_watch 0
tg --url $runner.url checkpoint unwatch runner.process.start $start_watch

# The child spawn must wait rather than fail while the parent index is held.
let held = try { job recv --tag $build --timeout 5sec } catch { null }
if $held != null {
	error make { msg: "the build completed while the parent process index was held" }
}

# Release the index. The child spawn and build must complete.
tg --url $runner.url checkpoint continue runner.process.index.started $index_watch 0
tg --url $runner.url checkpoint unwatch runner.process.index.started $index_watch
let output = try { job recv --tag $build --timeout 30sec } catch { null }
if $output == null {
	error make { msg: "the build did not complete after the parent process index was released" }
}
success $output "the build must succeed after the parent process index is ready"

let file = $output.stdout | str trim
let read = tg --url $local.url get $file --depth inf | complete
success $read "the user must read the child output"
