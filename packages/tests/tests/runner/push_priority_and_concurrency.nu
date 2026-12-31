use ../../util/test.nu *

# With a capacity of one, blocked command submissions leave room for independent outcomes.

let root_token = random chars
let remote = server spawn --name remote --config {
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
	sync: { push_channel_capacity: 1 },
	runner: {
		capacity: { cpus: 2 },
		id: $created.data.id,
		push_concurrency: 1,
		remote: "default",
		token: $created.token.string,
	},
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let command_started = checkpoint watch runner.process.command.sync.started --url $runner.url
let outcome_started = checkpoint watch runner.process.outcome.sync.started --url $runner.url

let path = artifact {
	tangram.ts: '
		export default async () => {
			const a = await tg.build(child1);
			const b = await tg.build(child2);
			return tg.directory({ a, b });
		};
		export const child1 = () => tg.file("one");
		export const child2 = () => tg.file("two");
	',
}
let referent = tg --url $local.url build --remote --detach $path
let root = $referent | referent node
let root_buffered = checkpoint watch runner.process.buffered --params { process: $root } --url $runner.url

# Hold the shortcut commands while the scheduled process finishes.
checkpoint wait $command_started | ignore
checkpoint pass $root_buffered | ignore
checkpoint unwatch $root_buffered
checkpoint unwatch $outcome_started
checkpoint unwatch $command_started

let outcome = timeout 30s tg --url $local.url wait $referent | complete
success $outcome 'the build should succeed'
let dir = $outcome.stdout | from json | get output.value
let read = timeout 30s tg --url $local.url get $dir --depth inf | complete
success $read 'the output directory should be readable from the remote'
