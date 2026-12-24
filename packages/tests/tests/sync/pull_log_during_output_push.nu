use ../../util/test.nu *

# A log referent authorizes a pull while the runner is still transferring the finished blob.

let root_token = random chars

# Spawn the remote and create the runner.
let remote = server spawn --cloud --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],

}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}

# Alice builds and Bob pulls.
let alice = tg --url $remote.url login --raw --name alice | from json
let alice_local = server spawn --name alice-local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let bob = tg --url $remote.url login --raw --name bob | from json
let bob_local = server spawn --name bob-local --config {
	remotes: { entries: { default: { token: $bob.token, url: $remote.url } } },
}

# The build writes a log that the runner includes in its outcome sync.
let path = artifact {
	tangram.ts: '
		export default () => { console.log("hello"); return tg.file("output"); };
	'
}

# Hold the outcome sync.
let push_watch = (
	tg --url $runner.url checkpoint watch runner.process.outcome.sync.started
	| from json
	| get watch
)

# Start the build and wait for it to reach its outcome sync.
let process = tg --url $alice_local.url build --detach --remote --user $alice.user.id $path | referent node
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.outcome.sync.started $push_watch | complete
success $output "the build should reach its outcome sync"

# Wait for the process to finish.
timeout 30s tg --url $alice_local.url wait $process | ignore
tg --url $remote.url --token $alice.token index

# Bob reads the log while the push is held.
tg --url $remote.url --token $alice.token grant $bob.user.id process_node $process
tg --url $remote.url --token $alice.token grant $bob.user.id process_node_log_objects $process
tg --url $remote.url --token $alice.token index --database
let output = tg --url $bob_local.url get --remote $process | from json
let log = $output.log
let pull = job spawn {
	let job_id = job id
	let output = tg --url $bob_local.url pull $log | complete
	$output | job send --tag $job_id 0
}
let output = try { job recv --tag $pull --timeout 5sec } catch { null }
if $output != null {
	error make { msg: $"the pull should wait while the push is held: ($output)" }
}

# Release the sync. The pull completes and Bob reads the log.
tg --url $runner.url checkpoint continue runner.process.outcome.sync.started $push_watch 0
tg --url $runner.url checkpoint unwatch runner.process.outcome.sync.started $push_watch
success (job recv --tag $pull --timeout 30sec) "bob's pull should complete"
let output = tg --url $bob_local.url log $process --no-timeout | complete
success $output "bob should read the finished log"
snapshot ($output.stdout | str trim) 'hello'
