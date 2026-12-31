use test.nu *

export def --env spawn_without_search [--checkpoints --cloud --runner-config: record = {}] {
	let root_token = random chars
	let remote = server spawn --cloud=$cloud --name remote --config {
		checkpoints: $checkpoints,
		authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
		indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
		roles: [api indexer scheduler],
		verification: { permissions: { searches: false } },
		scheduler: { durable: true },
	}
	let created = tg --url $remote.url --token $root_token runner create | from json
	let runner = server spawn --name runner --config ({
		checkpoints: $checkpoints,
		remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
		roles: [api indexer runner],
		vfs: true,
		verification: { permissions: { searches: false } },
		runner: { id: $created.data.id, remote: "default", token: $created.token.string },
	} | merge deep $runner_config)
	let alice = tg --url $remote.url login --raw --name alice | from json

	let local = server spawn --name local --config {
		remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
	}
	{ local: $local, remote: $remote, root_token: $root_token, runner: $runner }
}
