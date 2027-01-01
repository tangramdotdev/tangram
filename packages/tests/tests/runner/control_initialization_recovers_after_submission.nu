use ../../util/test.nu *

# A successful Start must remain recoverable when the remote crashes before indexing it.
let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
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
let run_watch = tg --url $runner.url checkpoint watch runner.process.start | from json | get watch
let path = artifact { tangram.ts: 'export default async () => tg.run(await tg.file({ contents: "#!/bin/sh\nprintf 42", executable: true })).sandbox(true);' }
let spawned = tg --url $local.url build --remote --detach --raw --user $alice.user.id $path | from json
let parent = $spawned.process | split row '?' | first
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $run_watch | complete)
tg --url $remote.url --token $root_token index --database
let start_watch = tg --url $remote.url --token $root_token checkpoint watch process.control.start.received | from json | get watch
let response_watch = tg --url $runner.url checkpoint watch runner.process.control.start.succeeded | from json | get watch
tg --url $runner.url checkpoint continue runner.process.start $run_watch 0
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s process.control.start.received $start_watch | complete)
let write_watch = tg --url $remote.url --token $root_token checkpoint watch index.write | from json | get watch
tg --url $remote.url --token $root_token checkpoint unwatch process.control.start.received $start_watch
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s index.write $write_watch | complete)
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.control.start.succeeded $response_watch | complete)
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $run_watch | complete)

# Kill rather than gracefully drain the queued write.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
let remote = server start $remote
tg --url $runner.url checkpoint unwatch runner.process.control.start.succeeded $response_watch
tg --url $runner.url checkpoint unwatch runner.process.start $run_watch
let output = timeout 60s tg --url $local.url wait --remote $parent | complete
success $output "the process must recover its acknowledged initialization after a crash"
assert equal ($output.stdout | from json | get exit) 0 $output.stdout
