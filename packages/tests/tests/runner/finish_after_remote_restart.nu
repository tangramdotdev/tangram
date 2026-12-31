use ../../util/test.nu *

# A runner whose control streams cannot reach the remote on their first attempts to reconnect keeps reconnecting, so a process that finishes while the remote is down delivers its outcome once the remote returns.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: {
		client: { request_retry: { max_retries: 0 } },
		entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } },
	},
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let path = artifact {
	tangram.ts: 'export default () => "outcome";'
}

# Hold the process before it finishes, and stop the remote.
let stored = checkpoint watch runner.process.output.stored --url $runner.url
let process = tg --url $remote.url --token $root_token build --detach $path | referent node
checkpoint wait $stored | ignore
server stop $remote

# Let the process finish while the remote is down, and start the remote, which receives the outcome from the runner.
checkpoint unwatch $stored
let remote = server start $remote
let output = timeout 30s tg --url $remote.url --token $root_token wait $process | complete
success $output 'the remote should receive the outcome'
let outcome = $output.stdout | from json
assert equal $outcome.exit 0 'the process should succeed'
assert equal $outcome.output 'outcome'
