use ../../util/test.nu *

# Pulling two files that reuse an already-cached blob and indexing them out of put order retains the newer pull's checkout after cleaning.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	advanced: { checkpoints: true },
	remotes: { default: { url: $remote.url } },
}

let contents = 'shared blob across out-of-order pulls'
let blob_value = ['tg.blob(' ($contents | to json) ')'] | str join
let blob = tg --url $remote.url put --no-tokens $blob_value | referent node
let file_a = (
	tg --url $remote.url put --no-tokens (['tg.file({"contents":' $blob '})'] | str join)
	| referent node
)
let file_b = (
	tg --url $remote.url put --no-tokens (['tg.file({"contents":' $blob ',"executable":true})'] | str join)
	| referent node
)

# Put the blob inline on the local server first, so both pulls load it as an existing blob.
tg --url $local.url put --no-tokens $blob_value | ignore
tg --url $local.url index

# Pull file A and hold it after it updates the cache and before it enqueues its index write.
let enqueue = checkpoint watch sync.get.index.checkout --url $local.url
let pull_a = job spawn {
	let job_id = job id
	let output = tg --url $local.url pull $file_a | complete
	$output | job send --tag $job_id 0
}
let hit_a = checkpoint wait $enqueue

# Pull file B and let its newer put index first.
let pull_b = job spawn {
	let job_id = job id
	let output = tg --url $local.url pull $file_b | complete
	$output | job send --tag $job_id 0
}
checkpoint pass $enqueue --after $hit_a.hit | ignore
success (job recv --tag $pull_b --timeout 10sec)
tg --url $local.url index

# Release file A's older index write so it is indexed after file B's newer put.
checkpoint continue $enqueue $hit_a.hit
checkpoint unwatch $enqueue
success (job recv --tag $pull_a --timeout 10sec)
tg --url $local.url index

# Tag only the blob, clean the unreferenced checkouts, and verify the blob remains readable without the remote.
server stop $remote
tg --url $local.url tag keep $blob
tg --url $local.url clean
assert equal (tg --url $local.url read $blob) $contents
