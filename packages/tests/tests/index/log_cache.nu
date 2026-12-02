use ../../util/test.nu *

# Live logs expire after finish, while nonempty blobs and null empty logs remain readable.
for cache in [lmdb rocksdb fjall] {
	let local = server spawn --name local --now '2026-01-01T00:00:00Z' --config {
		advanced: { checkpoints: true },
		cache: { kind: $cache },
		indexer: { log_cache: { batch_size: 1 } },
		process: { log_ttl: 0 },
		scheduler: { runner_ttl: 300 },
	}
	let watch = tg checkpoint watch indexer.log_cache.delete | from json | get watch
	let path = artifact { tangram.ts: 'export default function () { console.log("stdout"); console.error("stderr"); }' }
	let empty_path = artifact { tangram.ts: 'export default function () {}' }
	let process = tg build --no-tokens --detach $path | referent node
	let empty_process = tg build --no-tokens --detach $empty_path | referent node
	timeout 10s tg wait $process | ignore
	timeout 10s tg wait $empty_process | ignore

	# Advance the clock to wake log cache cleaning, and wait for it to delete the nonempty live log.
	advance_time $local 1min
	let hit = tg checkpoint wait --timeout 10s indexer.log_cache.delete $watch | from json
	assert equal $hit.params.process $process
	tg checkpoint continue indexer.log_cache.delete $watch $hit.hit
	let data = tg get --no-tokens $process | from json
	assert ($data.log? | is-not-empty)
	let output = tg log --no-timeout $process | complete
	success $output
	assert equal $output.stdout "stdout\n"
	assert equal $output.stderr "stderr\n"

	let empty_data = tg get --no-tokens $empty_process | from json
	assert equal $empty_data.log? null
	let empty_output = timeout 10s tg log --no-timeout $empty_process | complete
	success $empty_output
	assert equal $empty_output.stdout ""
	assert equal $empty_output.stderr ""
	tg checkpoint unwatch indexer.log_cache.delete $watch
}
