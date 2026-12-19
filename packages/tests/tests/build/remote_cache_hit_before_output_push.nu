use ../../util/test.nu *

# A finished remote process is a cache hit while the runner is still pushing its output. Readers of the output wait for the push to complete instead of failing.

let root_token = random chars

# Spawn the remote and create the runner.
let remote = server spawn --cloud --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],

}
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn the runner with checkpoints enabled.
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.token },

}

# Create user credentials and spawn two local servers so that the second build cannot hit the first local server's cache.
let alice = tg --url $remote.url login --verbose --name alice | from json
let local_first = server spawn --name local-first --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },

}
let local_second = server spawn --name local-second --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },

}

# The build outputs a file so that the runner pushes its output.
let path = artifact {
	tangram.ts: '
		export default () => tg.file("hello");
	'
}

# Hold the outcome sync.
let push_watch = (
	tg --url $runner.url checkpoint watch runner.process.outcome.sync.started
	| from json
	| get watch
)

# Start the first build and wait for it to reach its outcome sync.
let process = tg --url $local_first.url build --no-tokens --detach --remote --user $alice.user.id $path | referent node
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.outcome.sync.started $push_watch | complete
success $output "the first build should reach its outcome sync"

# Index the first process, so that the second build finds it, and require a cached process, so that a new process cannot win over the cache hit.
tg --url $remote.url --token $root_token index

# The second build must be a cache hit for the first process while its outcome sync is held.
let cached = tg --url $local_second.url build --cached --no-tokens --detach --remote --user $alice.user.id $path | referent node
assert equal $cached $process "the second build should reuse the first process while its outcome sync is held"

# The cached process's wait completes and names the output file.
let output = timeout 30s tg --url $local_second.url wait $cached | from json
let file = $output.output.value

# Reading the output blocks while the push is held.
let read = job spawn {
	let job_id = job id
	let output = tg --url $local_second.url read $file | complete
	$output | job send --tag $job_id 0
}
let output = try { job recv --tag $read --timeout 3sec } catch { null }
if $output != null {
	error make { msg: $"the output read should wait while the push is held: ($output)" }
}

# Release the sync. The read carries the authorization token for the process sync, so it retries until the contents land.
tg --url $runner.url checkpoint continue runner.process.outcome.sync.started $push_watch 0
tg --url $runner.url checkpoint unwatch runner.process.outcome.sync.started $push_watch

# The read completes with the pushed contents.
let output = job recv --tag $read --timeout 30sec
success $output "the output read should complete after the push finishes"
snapshot ($output.stdout | str trim) 'hello'
