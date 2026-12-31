use ../../util/test.nu *

# Reconnecting to the server without restarting the runner preserves its running processes.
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
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, id: $created.data.id, remote: "default", token: $created.token.string },
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			return 42;
		}
	',
}

# Hold the process on the runner after it exits and before it finishes.
let exit_watch = tg --url $runner.url checkpoint watch runner.process.exit | from json | get watch
let id = tg --url $local.url build --wait --remote --detach $path | referent node
assert equal (tg --url $remote.url --token $root_token get $id | from json | get status) "started"
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.exit $exit_watch | complete) "the process must run on the runner"

# Restart the remote while the runner holds the process.
let remote_pid = server_pid $remote.directory
kill --signal 9 $remote_pid
wait_for_exit $remote_pid "the remote server must exit"
let remote = server start $remote

# Let the process finish after the restart.
tg --url $runner.url checkpoint continue runner.process.exit $exit_watch 0
tg --url $runner.url checkpoint unwatch runner.process.exit $exit_watch

let output = timeout 60s tg --url $local.url process wait $id | complete
success $output "the process must finish after the runner reconnects"
let data = tg --url $remote.url --token $root_token get $id | from json
assert equal $data.status "finished"
let error = $data | get -o error
let error = if ($error | describe) == "string" { tg --url $remote.url --token $root_token get $error } else { $error | to json --raw }
assert equal $data.exit 0 $"the process must survive the control reconnect: ($error)"
