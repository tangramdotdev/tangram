use ../../util/test.nu *

# When multiple pushes queue before the single runner sync connects, a runner prioritizes scheduled outcomes ahead of shortcut outcomes and shortcut commands.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, url: $remote.url } },
	roles: [api indexer runner],
	runner: {
		cpus: 2,
		id: $created.data.id,
		remote: "default",
		token: $created.token.token,
	},
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}

let push_connect = checkpoint watch runner.push.connect --url $runner.url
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
let referent = tg --url $local.url build --remote --detach $path | str trim
let root = $referent | referent node
let root_buffered = checkpoint watch runner.process.buffered --params { process: $root } --url $runner.url

# Wait until the runner reaches its push connection checkpoint and the root process finishes and buffers its outcome push.
checkpoint wait $push_connect | ignore
checkpoint pass $root_buffered | ignore
checkpoint unwatch $root_buffered

# Release the runner sync connection. The first outcome push to start must be the root scheduled outcome push.
checkpoint unwatch $push_connect
let first_outcome = checkpoint wait $outcome_started
assert equal $first_outcome.params.process $root 'the scheduled outcome push must run ahead of shortcut pushes'

# Release the remaining outcome pushes, then verify the shortcut command pushes run.
checkpoint unwatch $outcome_started
let first_command = checkpoint wait $command_started
assert ($first_command != null) 'the shortcut command pushes should run after the higher-priority pushes'
checkpoint unwatch $command_started

let outcome = timeout 30s tg --url $local.url wait $referent | complete
success $outcome 'the build should succeed'
let dir = $outcome.stdout | from json | get output.value
let read = timeout 30s tg --url $local.url get $dir --depth inf | complete
success $read 'the output directory should be readable from the remote'
