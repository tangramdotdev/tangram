use ../../util/test.nu *

# FoundationDB must split an update batch that exceeds its transaction size limit.
let local = server spawn --cloud --config {
	checkpoints: true,
	index: {
		transaction_size_limit: 262_144,
		write: {
			default: { batch_bytes: 65_536 },
			priority: { batch_bytes: 65_536 },
		},
	},
	indexer: { cleaning: false },
	tracing: { stderr_format: 'json' },
}
let watch = tg checkpoint watch indexer.update.storage_and_metadata.batch | from json | get watch
tg checkpoint wait indexer.update.storage_and_metadata.batch $watch | ignore

# Distinct children make the queued updates of the directories exceed the transaction size limit, while the put and the update of each directory fit within it.
0..<32 | par-each { |directory|
	let entries = 0..<128 | each { |child|
		let hash = ($directory * 128 + $child) | into string | fill --alignment right --character '0' --width 51
		{ name: ($child | into string), id: $'fil_01($hash)0' }
	} | transpose --header-row --as-record
	{ entries: $entries } | to json --raw | tg object put --bytes --kind directory | ignore
} | ignore

# Index, and release the held batch once the index wait reaches the updates, so that the batch contains every directory.
let updates = tg checkpoint watch --count index.wait.updates | from json | get watch
let index = job spawn {
	let job_id = job id
	let output = timeout 30 tg index | complete
	$output | job send --tag $job_id 0
}
tg checkpoint wait index.wait.updates $updates | ignore
tg checkpoint unwatch index.wait.updates $updates
tg checkpoint unwatch indexer.update.storage_and_metadata.batch $watch
let output = job recv --tag $index
success $output 'the oversized update batch must drain'
