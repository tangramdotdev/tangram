use ../../util/test.nu *

# The token of the sync that pushed a remote process's output authorizes a read of the output while the remote fails to record the sync in its index, and after the remote records it.
let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.token },
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}

# The build returns a directory that the runner creates and pushes to the remote.
let path = artifact {
	tangram.ts: 'export default () => tg.directory({ "hello.txt": tg.file("hello") });',
}
let output = tg --url $local.url put --no-tokens 'tg.directory({ "hello.txt": tg.file("hello") })' | referent node

# Hold the runner's push of the build's outcome.
let outcome = checkpoint watch --url $runner.url runner.process.outcome.sync.started
let referent = tg --url $local.url build --remote --cached=false --detach $path | str trim
let process = $referent | referent node
checkpoint wait $outcome --timeout 50sec | ignore

# Wait for the build to finish while the outcome sync is paused, and get the output's scoped sync token.
success (tg --url $local.url wait $referent | complete) 'the build should finish'
let data = tg --url $local.url process get --remote $process | from json
assert equal ($data.output.node.value | referent node) $output
let tokens = $data.output.node.value | referent tokens remote
assert equal ($tokens | length) 1
let body = $tokens | first | token body
assert equal $body.resource $output
let sync = $body.sync
assert ($sync | str starts-with 'syn_')

# Make the remote's waits for indexing fail, so that the remote cannot record the outcome's sync in its index, and then release the push.
let panic = tg --url $remote.url --token $root_token checkpoint watch --panic indexer.wait.complete | from json | get watch
let finished = checkpoint watch --url $runner.url runner.process.outcome.sync.finished --params { process: $process }
let failed = checkpoint watch --url $remote.url --token $root_token sync.service.record.failed --params { id: $sync }
checkpoint unwatch $outcome

# Wait for the runner's outcome push to finish even while indexing waits fail, and for an attempt to await indexing to fail.
checkpoint pass $finished | ignore
checkpoint unwatch $finished
checkpoint wait $failed | ignore

# Read the output with the sync token while the index has not recorded the sync.
let token = $tokens | first | url encode --all
let url = $'($output)?tokens[remote][0]=($token)'
let get = timeout 15s tg --url $local.url object get --remote --bytes $url | complete
success $get 'the sync token should authorize the output while the index has not recorded the sync'

# Let the remote finish indexing the outcome.
tg --url $remote.url --token $root_token checkpoint unwatch indexer.wait.complete $panic
checkpoint unwatch $failed
success (tg --url $remote.url --token $root_token index | complete) 'the remote should finish indexing'

# Read the output with the sync token once the index has recorded the sync.
let get = timeout 15s tg --url $local.url object get --remote --bytes $url | complete
success $get 'the sync token should authorize the output once the index has recorded the sync'
