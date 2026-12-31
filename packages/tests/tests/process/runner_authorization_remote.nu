use ../../util/test.nu *

# The runner's own credentials do not grant a caller access.

let remote_root = random chars
let runner_root = random chars
let remote = server spawn --name remote --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true,
	authentication: { root: { token: $remote_root }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $remote_root runner create | from json
let runner = server spawn --name runner --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true,
	authentication: { root: { token: $runner_root }, users: { providers: { insecure: true } } },
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let alice = tg --url $runner.url login --raw --name alice | from json
tg --url $runner.url --token $alice.token remote put default $remote.url
let finish_watch = tg --url $runner.url --token $runner_root checkpoint watch runner.process.finish | from json | get watch
let path = artifact { tangram.ts: 'export default () => tg.file("private output");' }
let id = checkin push $remote $path --token $remote_root
let spawned = tg --url $remote.url --token $remote_root build --detach --raw $id | from json
let process = $spawned.process
tg --url $runner.url --token $runner_root checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore

let remote_socket = $remote.url | str replace 'http+unix://' '' | url decode | path expand
let runner_socket = $runner.url | str replace 'http+unix://' '' | url decode | path expand
let remote_response = http get --unix-socket $remote_socket --headers { Authorization: $'Bearer ($remote_root)' } $'http://localhost/processes/($process)'

let headers = { Authorization: $'Bearer ($alice.token)' }
let query = { location: remote } | url build-query
let denied = http get --allow-errors --full --unix-socket $runner_socket --headers $headers $'http://localhost/processes/($process)?($query)'
assert equal $denied.status 404 "the runner's own remote credentials must not authorize the reader"

# Grant Alice access on the runner and on the scheduler.
let remote_alice = tg --url $runner.url --token $alice.token login --remote=default --raw --name alice | from json
tg --url $remote.url --token $remote_root grant $remote_alice.user.id process_parent $process
tg --url $runner.url --token $runner_root grant $alice.user.id process_parent $process
tg --url $remote.url --token $remote_root index --database
tg --url $runner.url --token $runner_root index --database
let output = http get --max-time 10sec --unix-socket $runner_socket --headers $headers $'http://localhost/processes/($process)?($query)'
assert equal $output.location remote
assert equal $output.data.status started
# The sandbox's runner capabilities must not leak either.
let sandbox = $remote_response.data.sandbox
let denied = http get --allow-errors --full --unix-socket $runner_socket --headers $headers $'http://localhost/sandboxes/($sandbox)?location=remote'
assert equal $denied.status 404

# Wait through both servers.
let targets = [
	{ location: remote, reader: $alice.token, root: $runner_root, server: $runner },
	{ location: local, reader: $remote_alice.token, root: $remote_root, server: $remote },
]
let waits = $targets | each { |target|
	let params = { process: $process } | to json --raw
	let attach_watch = tg --url $target.server.url --token $target.root checkpoint watch process.wait.attach --params $params | from json | get watch
	let socket = $target.server.url | str replace 'http+unix://' '' | url decode | path expand
	let headers = { Accept: 'text/event-stream', Authorization: $'Bearer ($target.reader)' }
	let query = { lease: $spawned.lease, location: $target.location } | url build-query
	let wait_job = job spawn {
		let job_id = job id
		let response = http post --raw --max-time 30sec --unix-socket $socket --headers $headers $'http://localhost/processes/($process)/wait?($query)' ''
		$response | job send --tag $job_id 0
	}
	tg --url $target.server.url --token $target.root checkpoint wait --timeout 10s process.wait.attach $attach_watch | ignore
	tg --url $target.server.url --token $target.root checkpoint unwatch process.wait.attach $attach_watch
	{ job: $wait_job, target: $target }
}

tg --url $runner.url --token $runner_root checkpoint continue runner.process.finish $finish_watch 0
tg --url $runner.url --token $runner_root checkpoint unwatch runner.process.finish $finish_watch
timeout 30s tg --url $remote.url --token $remote_root wait $process | ignore

for wait in $waits {
	let response = job recv --tag $wait.job --timeout 10sec
	let output = $response | into string | lines | window 2 | where {|pair| $pair.0 == 'event: outcome' } | last | get 1 | str substring 6.. | from json
	assert equal $output.exit 0
	assert ($output.output.value | str starts-with 'fil_')
}
