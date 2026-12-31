use ../../util/test.nu *

# A runner preserves its sandboxes across a scheduler restart and assigns child work to the new scheduler.

let root_token = random chars
let config = {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, id: 'idx_0000000000000000000000000000', index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 }, durable: true },
}
let remote = server spawn --name remote --config $config
let created = tg --url $remote.url --token $root_token runner create | from json

let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: {
		entries: {
			default: {
				token: $created.token.string
				trusted: true,
				url: $remote.url,
			},
		}
	},
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
	runner: {
		capacity: { cpus: 1 },
		overcommit: { cpu: 1 },
		id: $created.data.id
		remote: "default",
		scheduler_ttl: 3,
		token: $created.token.string
	},
}

let local = server spawn --name local --config {
	remotes: {
		entries: {
			default: {
				token: $root_token
				url: $remote.url,
			},
		}
	},
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			return await tg.build(child).sandbox();
		}

		export function child() {
			return 42;
		}
	',
}

let start_watch = (
	tg --url $runner.url checkpoint watch runner.process.start
	| from json
	| get watch
)
let process = tg --url $local.url build --detach --remote $path | referent node

# Hold the runner after it installs the parent sandbox, then replace the
# scheduler before the parent requests its child sandbox.
tg --url $runner.url checkpoint wait runner.process.start $start_watch | ignore

let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid

let remote = server start $remote

tg --url $runner.url checkpoint continue runner.process.start $start_watch 0
tg --url $runner.url checkpoint unwatch runner.process.start $start_watch

let output = tg --url $local.url wait $process | from json
assert equal $output.output 42
