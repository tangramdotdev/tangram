use ../../util/test.nu *

# A restarted runner destroys its previous sandboxes and finishes their processes before the scheduler ttl expires.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true, runner_ttl: 300 },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, id: $created.data.id, remote: "default", token: $created.token.string },
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.sleep(600);
		}
	',
}
let id = tg --url $local.url build --wait --remote --detach $path | referent node
assert equal (tg --url $remote.url --token $root_token get $id | from json | get status) "started"

let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid "the runner must exit"
let runner = server start $runner
let trivial = artifact { tangram.ts: 'export default () => 42' }
success (timeout 60s tg --url $local.url build --remote $trivial | complete) "the restarted runner must accept work after cleanup"

let output = timeout 10s tg --url $local.url process wait $id | complete
assert equal $output.exit_code 0 "the old process must finish after the runner restarts"
let data = tg --url $remote.url --token $root_token get $id | from json
assert equal $data.status "finished"
assert equal $data.exit 1
assert equal $data.error.code "internal"
assert equal $data.error.message "runner restarted"

assert equal (tg --url $remote.url --token $root_token sandbox get $data.sandbox | from json | get status) destroyed
