use ../../util/test.nu *

# Read the output through the runner sync and through the indexed root permission.
let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# The build returns a directory that the runner creates and pushes to the remote.
let path = artifact {
	tangram.ts: 'export default () => tg.directory({ "hello.txt": tg.file("hello") });',
}
let output = tg --url $local.url put 'tg.directory({ "hello.txt": tg.file("hello") })' | referent node

# Hold the runner's push of the build's outcome.
let outcome = checkpoint watch --url $runner.url runner.process.outcome.sync.started
let referent = tg --url $local.url build --remote --cached=false --detach $path
let process = $referent | referent node
checkpoint wait $outcome --timeout 50sec | ignore

# Wait for the build to finish while the outcome sync is paused.
success (tg --url $local.url wait $referent | complete) 'the build should finish'
let data = tg --url $local.url process get --remote $process | from json
assert equal ($data.output.value | referent node) $output
let finished = checkpoint watch runner.process.outcome.sync.finished --url $runner.url --params { process: $process }
checkpoint unwatch $outcome
checkpoint wait $finished | ignore

# The process reader can use the output ID before indexing.
success (tg --url $remote.url --token $alice.token object get --bytes $output | complete) 'Alice should be able to read her output by ID'

# The output stays private before and after indexing.
let bob = tg --url $remote.url login --raw --name bob | from json
failure (tg --url $remote.url --token $bob.token object get --bytes $output | complete) 'the id alone must not authorize the read'
checkpoint unwatch $finished
tg --url $remote.url --token $root_token index
success (tg --url $remote.url --token $alice.token object get --bytes $output | complete) 'Alice should retain access after indexing'
failure (tg --url $remote.url --token $bob.token object get --bytes $output | complete) 'indexing should not give Bob access'
