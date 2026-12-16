use ../../util/test.nu *

# Look up a missing process as a user who needs a permission search in FoundationDB.
let root_token = random chars
let local = server spawn --cloud --config {
	advanced: { checkpoints: true }
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
}
let alice = tg login --verbose --name alice | from json
tg --token $root_token index --database

# Pause an unrelated object put after its write reaches the index.
let batch = checkpoint watch indexer.update.storage_and_metadata.batch --token $root_token
checkpoint wait $batch | ignore
tg --token $root_token put --no-tokens 'tg.file("unrelated")' | ignore
tg --token $root_token index --no-updates

let id = 'pcs_0006h7mn2wx5vfdd93t5ycq65rxg'
let output = timeout 10s tg --token $alice.token process get $id | complete
checkpoint unwatch $batch
assert equal $output.exit_code 1 "the missing process lookup should fail without waiting for the file's metadata"
