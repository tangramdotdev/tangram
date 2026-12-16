use ../../util/test.nu *

# Restart a sandbox while an unrelated file is waiting for metadata.

let local = server spawn --config { advanced: { checkpoints: true } }

# Index the stop before holding the metadata update.
let sandbox = tg sandbox create --wait --no-tokens | referent node
tg sandbox stop --wait $sandbox
tg index

# Wait for the file's write while its metadata update is paused.
let batch = checkpoint watch indexer.update.storage_and_metadata.batch
checkpoint wait $batch | ignore
tg put --no-tokens 'tg.file("unrelated")' | ignore
tg index --no-updates

let output = timeout 10s tg sandbox start --wait $sandbox | complete
checkpoint unwatch $batch
success $output "the sandbox should restart without waiting for the file's metadata"
assert equal (tg sandbox get $sandbox | from json | get data.status) started
