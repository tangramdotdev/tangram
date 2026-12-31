use ../../util/test.nu *

# A process lookup can wait for its writes while the only ordinary wait batch is still awaiting remote object puts.
let local = server spawn --config {
	checkpoints: true,
	indexer: { request: { wait_concurrency: 1 } },
}
let wait = checkpoint watch indexer.request.wait
let job = job spawn {
	let id = job id
	tg index --no-updates | complete | job send --tag $id 0
}
checkpoint wait $wait | ignore

# A missing process forces an index lookup and a retry after the priority queue catches up.
let complete = checkpoint watch indexer.wait.complete --params { priority: true }
let lookup = job spawn {
	let id = job id
	tg process get --local pcs_0000000000000000000000000000 | complete | job send --tag $id 0
}
checkpoint wait $complete | ignore
checkpoint unwatch $complete

# Permission verification may still need ordinary writes after the process lookup.
checkpoint unwatch $wait
success (job recv --tag $job --timeout 10sec)
let result = job recv --tag $lookup --timeout 10sec
failure $result
assert ($result.stderr | str contains 'failed to find the process')
