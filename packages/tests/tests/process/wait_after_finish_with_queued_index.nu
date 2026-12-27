use ../../util/test.nu *

# A wait that begins after the process finished on another server returns while the index still records it as queued.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	checkpoints: true,
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let path = artifact { tangram.ts: 'export default () => "done";' }
let insert = checkpoint watch runner.process.state.insert --url $runner.url
let process = tg --url $remote.url --token $root_token build --detach $path | referent node
checkpoint wait $insert | ignore
tg --url $remote.url --token $root_token index
let write = checkpoint watch index.write --url $remote.url --token $root_token
let linger = checkpoint watch runner.process.control.linger.finished --url $runner.url
checkpoint unwatch $insert
let submitted = checkpoint watch process.control.finish.submitted --url $remote.url --token $root_token
checkpoint pass $submitted | ignore
let output = timeout 20s tg --url $remote.url --token $root_token wait $process | complete
success $output 'the wait should return'
assert equal ($output.stdout | from json | get output) 'done'
