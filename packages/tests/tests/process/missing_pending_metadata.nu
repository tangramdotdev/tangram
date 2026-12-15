use ../../util/test.nu *

# Look up a missing process while an unrelated file is waiting for metadata.

let local = server spawn --config { advanced: { checkpoints: true } }

# Wait for the file's write while its metadata update is paused.
let batch = checkpoint watch indexer.update.storage_and_metadata.batch
checkpoint wait $batch | ignore
tg put --no-tokens 'tg.file("unrelated")' | ignore
tg index --no-updates

let id = 'pcs_0006h7mn2wx5vfdd93t5ycq65rxg'
let outputs = [children get log output signal status wait] | par-each { |command|
	let output = timeout 10s tg process $command $id | complete
	{ command: $command, output: $output }
}
checkpoint unwatch $batch
for entry in $outputs {
	assert equal $entry.output.exit_code 1 $"the ($entry.command) command should fail without waiting for the file's metadata"
}
