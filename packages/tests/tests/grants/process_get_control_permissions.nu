use ../../util/test.nu *

# A control read can authorize access to process output while it transfers.

let root = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler]
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } }
	roles: [api indexer runner]
	runner: { id: $created.data.id, remote: default, token: $created.token.string }
}
let reader = tg --url $remote.url login --raw --name reader | from json
let output_watch = tg --url $runner.url checkpoint watch runner.process.outcome.sync.started | from json | get watch
let path = artifact { tangram.ts: 'export default () => tg.file("control-sync-output");' }
let id = checkin push $remote $path --token $root
let spawned = tg --url $remote.url --token $root build --detach --raw $id | from json
let process = $spawned.process | referent node
tg --url $runner.url checkpoint wait --timeout 30s runner.process.outcome.sync.started $output_watch | ignore
tg --url $remote.url --token $root wait $process | ignore
tg --url $remote.url --token $root grant $reader.user.id process_node $process | ignore
tg --url $remote.url --token $root grant $reader.user.id process_node_output_objects $process | ignore
tg --url $remote.url --token $root index --database
let socket = $remote.url | str replace 'http+unix://' '' | url decode | path expand
let result = http get --max-time 10sec --unix-socket $socket --headers { Authorization: $'Bearer ($reader.token)' } $'http://localhost/processes/($process)'
let file = $result.data.output.value
let pull = job spawn {
	let job_id = job id
	let output = tg --url $remote.url --token $reader.token cat $file | complete
	$output | job send --tag $job_id 0
}
let pending = try { job recv --tag $pull --timeout 1sec } catch { null }
assert equal $pending null 'the pull must wait for the pending object transfer'
tg --url $runner.url checkpoint unwatch runner.process.outcome.sync.started $output_watch
let output = job recv --tag $pull --timeout 30sec
success $output
assert equal $output.stdout 'control-sync-output'

# Read the output through the index too.
let indexed = http get --max-time 10sec --unix-socket $socket --headers { Authorization: $'Bearer ($reader.token)' } $'http://localhost/processes/($process)'
let output = tg --url $remote.url --token $reader.token cat $indexed.data.output.value | complete
success $output
assert equal $output.stdout 'control-sync-output'
