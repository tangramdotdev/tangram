use ../../util/test.nu *

# Read an object with a new grant while an unrelated file is waiting for metadata.
let root_token = random chars
let local = server spawn --config {
	advanced: { checkpoints: true }
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
}
let alice = tg login --verbose --name alice | from json
let object = tg --token $root_token put --no-tokens 'tg.directory({})' | referent node
let expected = tg --token $root_token object get --bytes $object | into binary
tg --token $root_token index --database

# Hold the metadata update after the file reaches the index.
let batch = checkpoint watch indexer.update.storage_and_metadata.batch --token $root_token
checkpoint wait $batch | ignore
tg --token $root_token put --no-tokens 'tg.file("unrelated")' | ignore
tg --token $root_token index --no-updates

# Hold permission derivation so only the direct grant can authorize the read.
let permissions = checkpoint watch indexer.update.permission.batch --token $root_token
checkpoint wait $permissions | ignore

# Pause the database queue at a group write so that the grant is still pending when Alice reads the object.
let queue = checkpoint watch indexer.database_index_queue.named_node --token $root_token
tg --token $root_token group create example | ignore
checkpoint wait $queue | ignore
tg --token $root_token grant $alice.user.id object_node $object | ignore

# Let the grant reach the index after the first permission check misses it.
let retry = checkpoint watch verification.index.wait --token $root_token
let read = job spawn {
	let id = job id
	tg --token $alice.token object get --bytes $object | complete | job send --tag $id 0
}
checkpoint wait $retry | ignore
checkpoint unwatch $queue
checkpoint unwatch $retry
let output = job recv --tag $read --timeout 10sec
checkpoint unwatch $permissions
checkpoint unwatch $batch
success $output "the object should be readable as soon as the grant is indexed"
assert equal ($output.stdout | into binary) $expected
