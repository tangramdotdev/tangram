use ../../util/test.nu *

# The runner resumes a process after the remote interrupts its control stream and answers the first reconnect with a 503.
const proxy_path = path self ../../util/process_attach_proxy.js
let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let port = port
let log = mktemp
let ready = mktemp -d | path join ready
^mkfifo $ready
let socket = $remote.directory | path join socket
let proxy = job spawn { node $proxy_path $socket $port $log $ready unavailable-control }
success (timeout 30s cat $ready | complete) "the proxy should listen"
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: {
		client: { request_retry: { max_retries: 0 } },
		entries: { default: { token: $created.token.string, trusted: true, url: $'http://127.0.0.1:($port)' } },
	},
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let path = artifact {
	tangram.ts: 'export default () => "outcome";'
}

# Hold the outcome until the runner has reopened the control stream.
let stored = checkpoint watch runner.process.output.stored --url $runner.url
let header = checkpoint watch process.control.header --url $remote.url --token $root_token
let process = tg --url $remote.url --token $root_token build --detach $path | referent node
let start = checkpoint pass $header
checkpoint wait $stored | ignore
checkpoint wait $header --after $start.hit | ignore
checkpoint unwatch $header
checkpoint unwatch $stored
let output = timeout 30s tg --url $remote.url --token $root_token wait $process | complete
success $output 'the remote should receive the outcome'
let outcome = $output.stdout | from json
assert equal $outcome.exit 0 'the process should succeed'
assert equal $outcome.output 'outcome'
job kill $proxy
