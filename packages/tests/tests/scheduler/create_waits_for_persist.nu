use ../../util/test.nu *

# The runner starts the sandbox while the scheduler records it, and the create waits for the record.
let server = server spawn --config { checkpoints: true }
let persist = checkpoint watch scheduler.sandbox.persist
let url = $server.url
let create = job spawn {
	let id = job id
	tg --url $url sandbox create | complete | job send --tag $id 0
}
let sandbox = checkpoint wait $persist | get params.sandbox
success (timeout 30s tg sandbox status --until started $sandbox | complete) 'the sandbox should start before the scheduler records it'
assert equal (try { job recv --tag $create --timeout 0sec } catch { null }) null 'the create should wait for the record'

# The create returns the running sandbox once the indexer accepts the write.
checkpoint unwatch $persist
let output = job recv --tag $create --timeout 30sec
success $output 'the create should finish'
assert equal ($output.stdout | referent node) $sandbox
