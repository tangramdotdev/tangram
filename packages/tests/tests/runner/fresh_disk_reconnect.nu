use ../../util/test.nu *

# A remote runner that restarts on a fresh disk reconnects with the same ID, because the scheduler numbers the runner's connections only in its memory.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 }, durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let config = {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: {
		id: $created.data.id,
		remote: default,
		token: $created.token.string,
	},
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
}
let runner = server spawn --name runner --config $config
tg --url $remote.url --token $root_token sandbox create --wait | referent node | ignore

# Restart the runner, so that it connects again.
server stop $runner
let runner = server start $runner
tg --url $remote.url --token $root_token sandbox create --wait | referent node | ignore

# Crash the runner, and replace it with one that has the same ID and a fresh directory.
let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid
let runner = server spawn --name fresh --config $config

# The new runner accepts work.
let output = tg --url $remote.url --token $root_token sandbox create --wait | complete
success $output 'the fresh runner should accept a sandbox'
