use ../../util/test.nu *

# Restart a sandbox with a new grant while an unrelated file is waiting for metadata.
let root_token = random chars
let local = server spawn --config {
	advanced: { checkpoints: true }
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
}
let alice = tg login --verbose --name alice | from json
let sandbox = tg --token $root_token sandbox create --wait --no-tokens | referent node
tg --token $root_token sandbox stop --wait $sandbox
tg --token $root_token index --database

# Hold the metadata update after the file reaches the index.
let batch = checkpoint watch indexer.update.storage_and_metadata.batch --token $root_token
checkpoint wait $batch | ignore
tg --token $root_token put --no-tokens 'tg.file("unrelated")' | ignore
tg --token $root_token index --no-updates

# Pause the database queue at a group write so that the grant is still pending when Alice starts the sandbox.
let queue = checkpoint watch indexer.database_index_queue.named_node --token $root_token
tg --token $root_token group create example | ignore
checkpoint wait $queue | ignore
tg --token $root_token grant $alice.user.id parent $sandbox | ignore

# Let the grant reach the index after the first permission check misses it.
let retry = checkpoint watch verification.index.wait --token $root_token
let start = job spawn {
	let id = job id
	tg --token $alice.token sandbox start --wait $sandbox | complete | job send --tag $id 0
}
checkpoint wait $retry | ignore
checkpoint unwatch $queue
checkpoint unwatch $retry
let output = job recv --tag $start --timeout 10sec
checkpoint unwatch $batch
success $output "the sandbox should restart as soon as the grant is indexed"
assert equal (tg --token $alice.token sandbox get $sandbox | from json | get data.status) started
