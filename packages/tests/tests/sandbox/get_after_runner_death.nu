use ../../util/test.nu *

# A sandbox get issued after its runner dies must observe the end of the sandbox's boot without waiting for the control read timeout, and the sandbox is then destroyed.
let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	control: { read_timeout: 60 },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true, runner_ttl: 3 },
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
			await tg.sleep(120);
		}
	',
}
let id = tg --url $local.url build --wait --remote --detach $path | referent node
let sandbox = tg --url $remote.url --token $root_token get $id | from json | get sandbox
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) "started"

let runner_pid = server_pid $runner.directory
kill --signal 9 $runner_pid
wait_for_exit $runner_pid

# Wait for the get to read the index and wait on the runner's control, then advance the remote's clock past the runner ttl so that the scheduler expires the runner.
let index = checkpoint watch sandbox.get.index --params { sandbox: $sandbox } --token $root_token --url $remote.url
let get = job spawn {
	let job_id = job id
	tg --url $remote.url --token $root_token sandbox get $sandbox | complete | job send --tag $job_id 0
}
checkpoint pass $index | ignore
checkpoint unwatch $index
advance_time $remote 4sec
let output = job recv --tag $get --timeout 15sec
success $output "the sandbox get must complete before the control read timeout"
assert (($output.stdout | from json | get status) in [stopped destroyed]) "the pending get must observe the end of the boot once the runner expires"

# The sandbox, whose zero ttl lets it not stay stopped, is then destroyed.
success (timeout 30s tg --url $remote.url --token $root_token sandbox status --until destroyed $sandbox | complete) "the sandbox should be destroyed"

# Waiting for the sandbox returns the error that destroyed it.
let output = tg --url $remote.url --token $root_token sandbox wait $sandbox | complete
success $output
snapshot $output.stdout '
	{"error":{"code":"internal","message":"heartbeat expired"}}

'
