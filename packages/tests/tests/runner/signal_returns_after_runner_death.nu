use ../../util/test.nu *

# A signal whose runner dies after acknowledging the request but before responding must return rather than hang forever.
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
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}

# Spawn a long-running, non-cacheable process so that it is signalable and running on the runner.
let path = artifact {
	tangram.ts: 'export default async () => { console.log("ready"); await tg.sleep(120); };',
}
let spawned = tg --url $local.url spawn --remote --network --raw $path | from json
let process = $spawned.process
let log = timeout 30s tg --url $local.url process log --no-timeout --length 6 $process
assert equal $log ready

# Hold the runner after it receives and acknowledges the signal request but before it responds.
let signal_watch = tg --url $runner.url checkpoint watch runner.process.control.signal.received | from json | get watch
let local_socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let body = { signal: TERM } | to json --raw
let signal = job spawn {
	let job_id = job id
	let status = (
		$body | into binary | http post --allow-errors --headers { 'Content-Type': 'application/json' }
			--max-time 120sec --unix-socket $local_socket $'http://localhost/processes/($process)/signal'
		| metadata | get http_response.status
	)
	$status | job send --tag $job_id 0
}
success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.control.signal.received $signal_watch | complete) "the runner must receive the signal request"

# Kill the runner while it holds the acknowledged signal request, so that it never sends a response.
let runner_pid = server_pid $runner.directory
kill --signal 9 $runner_pid
wait_for_exit $runner_pid

# Advance the remote's clock past the runner ttl so that the scheduler expires the dead runner.
advance_time $remote 4sec

# The signal request must return rather than hang waiting for the response from the dead runner.
let status = try { job recv --tag $signal --timeout 30sec } catch { null }
assert ($status != null) "the signal request must return after the runner dies before responding"
assert equal $status 200
