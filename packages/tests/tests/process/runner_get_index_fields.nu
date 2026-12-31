use ../../util/test.nu *

# Runner gets fetch metadata and availability concurrently, preserving the requested region for those reads.

let root_token = random chars
let instance = instance --primary-region a --regions [{ name: a }]
let remote = server spawn --instance $instance --region a --url (instance region url $instance a) --name remote --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let alice = tg --url $runner.url login --raw --name alice | from json
tg --url $runner.url --token $alice.token remote put default $remote.url
let finish_watch = tg --url $runner.url --token $root_token checkpoint watch runner.process.finish | from json | get watch
let path = artifact { tangram.ts: 'export default () => "output";' }
let id = checkin push $remote $path --token $root_token
let process = tg --url $remote.url --token $root_token build --detach $id | referent node
tg --url $runner.url --token $root_token checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore
let socket = $runner.url | str replace 'http+unix://' '' | url decode | path expand
let remote_alice = tg --url $runner.url --token $alice.token login --remote=default --raw --name alice | from json
tg --url $remote.url --token $root_token grant $remote_alice.user.id process_node $process
tg --url $runner.url --token $root_token grant $alice.user.id process_node $process
tg --url $remote.url --token $root_token index --database
tg --url $runner.url --token $root_token index --database

# Hold both index-only reads; a sequential implementation cannot reach the second one.
let params = { id: $process } | to json --raw
let metadata_watch = tg --url $remote.url --token $root_token checkpoint watch process.metadata --params $params | from json | get watch
let availability_watch = tg --url $remote.url --token $root_token checkpoint watch process.availability --params $params | from json | get watch
let query = { availability: true, location: 'remote(a)', metadata: true } | url build-query
let read_job = job spawn {
	let job_id = job id
	let output = http get --max-time 30sec --unix-socket $socket --headers { Authorization: $'Bearer ($alice.token)' } $'http://localhost/processes/($process)?($query)'
	$output | job send --tag $job_id 0
}
tg --url $remote.url --token $root_token checkpoint wait --timeout 10s process.metadata $metadata_watch | ignore
tg --url $remote.url --token $root_token checkpoint wait --timeout 10s process.availability $availability_watch | ignore
tg --url $remote.url --token $root_token checkpoint unwatch process.metadata $metadata_watch
tg --url $remote.url --token $root_token checkpoint unwatch process.availability $availability_watch
let output = job recv --tag $read_job --timeout 10sec
assert equal $output.location remote
assert equal $output.data.status started
assert ('metadata' in ($output | columns)) "the owning index reports the metadata that it has for a started process"
assert ('availability' in ($output | columns))

# A nonexistent region is ignored for the runner data, but still fails when an index-only field needs routing.
let query = { location: 'remote(missing)', metadata: true } | url build-query
let output = http get --allow-errors --full --max-time 10sec --unix-socket $socket --headers { Authorization: $'Bearer ($alice.token)' } $'http://localhost/processes/($process)?($query)'
assert equal $output.status 500
tg --url $runner.url --token $root_token checkpoint unwatch runner.process.finish $finish_watch
