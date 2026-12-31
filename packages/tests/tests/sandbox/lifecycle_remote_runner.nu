use ../../util/test.nu *
use ../../util/lifecycle.nu *

# Every sandbox method can be called at every stage of a sandbox's lifecycle when its runner is on another server.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, id: 'idx_0000000000000000000000000000', index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 }, durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: {
		capacity: { cpus: 1 },
		id: $created.data.id,
		overcommit: { cpu: 1 },
		remote: default,
		token: $created.token.string,
	},
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
}

# Build the commands on a client server, which pushes them to the remote.
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}
let commands = lifecycle_commands
tg push $commands.hello
tg push $commands.spin

$env.TANGRAM_URL = $remote.url
$env.TANGRAM_TOKEN = $root_token

sandbox_lifecycle $commands
