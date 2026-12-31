use ../../util/test.nu *

# A runner that accepted a sandbox and cannot reach the remote on its first attempts to open the sandbox's control stream keeps trying, so the sandbox starts once the remote returns.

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
	runner: { id: $created.data.id, remote: default, sandbox_pool_size: 0, token: $created.token.string },
}

# Hold the runner before it opens the sandbox's control stream, and stop the remote once it has recorded the sandbox.
let connect = checkpoint watch runner.sandbox.control.connect --url $runner.url
let sandbox = tg --url $remote.url --token $root_token sandbox create --no-ttl | referent node
checkpoint wait $connect | ignore
tg --url $remote.url --token $root_token index
server stop $remote

# Let the runner open the control stream while the remote is down, and start the remote.
checkpoint unwatch $connect
let remote = server start $remote
let output = timeout 30s tg --url $remote.url --token $root_token sandbox status --until started $sandbox | complete
success $output 'the sandbox should start once the remote returns'
