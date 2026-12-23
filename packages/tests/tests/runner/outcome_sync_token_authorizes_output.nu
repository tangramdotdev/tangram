use ../../util/test.nu *

# Read the output through the runner sync and through the indexed root permission.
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

# Wait for the build to finish while the outcome sync is paused, and get the output token with the process as its subject.
success (tg --url $local.url wait $referent | complete) 'the build should finish'
let data = tg --url $local.url process get --remote $process | from json
assert equal ($data.output.node.value | referent node) $output
let tokens = $data.output.node.value | referent tokens remote
assert equal ($tokens | length) 1
let body = $tokens | first | token body
assert equal $body.resource $output
let sync = $body.sync
assert ($sync | str starts-with 'syn_')

assert equal $body.subject $process
let finished = checkpoint watch runner.process.outcome.sync.finished --url $runner.url --params { process: $process }
checkpoint unwatch $outcome
checkpoint wait $finished | ignore

# The process reader can use the output ID before indexing.
success (tg --url $remote.url --token $alice.token object get --bytes $output | complete) 'Alice should be able to read her output by ID'

# A separate user can read the output with its authorization token.
let bob = tg --url $remote.url login --verbose --name bob | from json
let token = $tokens | first | url encode --all
let url = $'($output)?tokens[local][0]=($token)'
failure (tg --url $remote.url --token $bob.token object get --bytes $output | complete) 'the id alone must not authorize the read'
success (tg --url $remote.url --token $bob.token object get --bytes $url | complete) 'the signed token should authorize the output'
checkpoint unwatch $finished
tg --url $remote.url --token $root_token index
success (tg --url $remote.url --token $alice.token object get --bytes $output | complete) 'Alice should retain access after indexing'
failure (tg --url $remote.url --token $bob.token object get --bytes $output | complete) 'indexing should not give Bob access'
success (tg --url $remote.url --token $bob.token object get --bytes $url | complete) 'the indexed permission should authorize the output'
