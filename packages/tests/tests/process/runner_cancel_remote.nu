use ../../util/test.nu *

# Cancellation can use runner state without changing the process owner or accepting an explicit local location.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let path = artifact {
	tangram.ts: 'export default async () => { console.log("ready"); await tg.sleep(120); };',
}
let id = checkin push $remote $path --token $root_token
let spawned = tg --url $remote.url --token $root_token spawn --raw $id | from json
let process = $spawned.process
let log = timeout 30s tg --url $remote.url --token $root_token process log --no-timeout --length 6 $process
assert equal $log ready

# A runner read confirms the state is present without changing its logical location.
let socket = $runner.url | str replace 'http+unix://' '' | url decode | path expand
let output = http get --max-time 10sec --unix-socket $socket $'http://localhost/processes/($process)?location=remote'
assert equal $output.location remote
assert equal $output.data.status started

# The same index entry must not be selected for a local AcquireLease request.
tg --url $runner.url index
let cached = timeout 10s tg --url $runner.url spawn --cached --local --raw $path | complete
failure $cached "a running remote process must not be treated as a local cache candidate"
assert ($cached.stderr | str contains "failed to find a cached process") $cached.stderr

# An explicit local request must not release the remote lease.
let query = { lease: $spawned.lease, location: local } | url build-query
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket $'http://localhost/processes/($process)/cancel?($query)' ''
assert equal $output.status 404

# A local wait must reject the running remote process instead of attaching a local cancellation guard.
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket --headers { Accept: 'text/event-stream' } $'http://localhost/processes/($process)/wait?($query)' ''
assert equal $output.status 404

let cancel_job = job spawn {
	let job_id = job id
	# Use the endpoint directly because the CLI resolves a location before cancelling.
	let query = { lease: $spawned.lease } | url build-query
	let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket $'http://localhost/processes/($process)/cancel?($query)' ''
	$output | job send --tag $job_id 0
}
let output = job recv --tag $cancel_job --timeout 10sec
assert equal $output.status 200 "cancellation without a location should use runner state"
assert ($output.body | from json | get released)
success (tg --url $runner.url cancel --remote $process $spawned.lease | complete) "explicit remote cancellation must still succeed"
timeout 30s tg --url $remote.url --token $root_token wait $process | ignore
tg --url $runner.url index
let query = { lease: $spawned.lease, location: local } | url build-query
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket $'http://localhost/processes/($process)/cancel?($query)' ''
assert equal $output.status 404 "finishing the process must preserve its remote location"

# Finished remote process data can still satisfy a local wait.
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket --headers { Accept: 'text/event-stream' } $'http://localhost/processes/($process)/wait?($query)' ''
assert equal $output.status 200
let output = $output.body | lines | window 2 | where {|pair| $pair.0 == 'event: outcome' } | last | get 1 | str substring 6.. | from json
assert equal $output.exit 1
