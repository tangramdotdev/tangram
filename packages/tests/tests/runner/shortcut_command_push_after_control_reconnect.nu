use ../../util/test.nu *

# A shortcut child's command push succeeds after the child's control connection reconnects.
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
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			const file = await tg.file({ contents: "#!/bin/sh\nprintf hello > \"$TANGRAM_OUTPUT\"", executable: true });
			return tg.build(file);
		}
	',
}

# Hold the child's command push until the child's control connection has started.
let push_watch = tg --url $runner.url checkpoint watch runner.process.command.sync.started | from json | get watch
let pushed_watch = tg --url $runner.url checkpoint watch runner.process.command.sync.finished | from json | get watch
let started_watch = tg --url $runner.url checkpoint watch runner.process.control.start.succeeded | from json | get watch
let spawned = tg --url $local.url build --remote --detach --raw $path | from json
let process = $spawned.process | split row '?' | first
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.command.sync.started $push_watch | complete) "the child's command push should start"
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.control.start.succeeded $started_watch | complete) "the child's control connection should start"
tg --url $runner.url checkpoint unwatch runner.process.control.start.succeeded $started_watch

# Crash and restart the remote without removing its runners, so that the child's control connection reconnects with a resume.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
let remote = server start $remote

# Release the push, which must still be authorized as the child's parent.
tg --url $runner.url checkpoint unwatch runner.process.command.sync.started $push_watch
let pushed = tg --url $runner.url checkpoint wait --timeout 60s runner.process.command.sync.finished $pushed_watch | complete
tg --url $runner.url checkpoint unwatch runner.process.command.sync.finished $pushed_watch
success $pushed "the child's command push should succeed after its control connection reconnects"
let output = timeout 60s tg --url $local.url wait --remote $process | complete
success $output "the build should succeed"
let output = $output.stdout | from json
assert equal $output.exit 0 ($output | to json)
