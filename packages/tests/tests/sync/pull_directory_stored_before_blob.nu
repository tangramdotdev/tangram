use ../../util/test.nu *

# A pull that finds its directory in the local index waits for the directory's blob, which an unfinished push has not stored on the remote yet.

let root_token = random chars

# The remote stores one object per batch so that the hold on the blob leaves the directory and the file stored.
let store = { object_max_batch: 1 }
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	sync: { get: { store: { lmdb: $store, memory: $store, scylla: $store } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let other = server spawn --name other --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let directory = tg --url $local.url put 'tg.directory({ "hello.txt": tg.file("hello") })' | referent node
let file = tg --url $local.url put 'tg.file("hello")' | referent node
let blob = tg --url $local.url put 'tg.blob("hello")' | referent node
tg --url $local.url index

# Hold the blob's store on the remote so that the push stays open.
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $blob }
let push = job spawn {
	let job_id = job id
	let output = tg --url $local.url push $directory | complete
	$output | job send --tag $job_id 0
}
checkpoint wait $store | ignore

# Start a pull, and hold its search for the directory until the directory and the file arrive.
let lookup = checkpoint watch sync.get.pending.index --url $other.url --params { id: $directory }
let stored = checkpoint watch sync.get.store.object.stored --url $other.url --params { id: $file }
let pull = job spawn {
	let job_id = job id
	let output = tg --url $other.url pull $directory | complete
	$output | job send --tag $job_id 0
}
checkpoint wait $lookup | ignore
checkpoint wait $stored | ignore
checkpoint unwatch $stored

# Index the directory without its descendants, and let the search find it.
let script = 'tg.directory({ "hello.txt": ' + $file + ' })'
assert equal (tg --url $other.url put $script | referent node) $directory
tg --url $other.url index
checkpoint unwatch $lookup

# The pull waits for the blob.
let output = try { job recv --tag $pull --timeout 3sec } catch { null }
if $output != null {
	error make { msg: $"the pull should wait while the push is held: ($output)" }
}

# Release the blob. Both the push and the pull complete.
checkpoint unwatch $store
success (job recv --tag $push --timeout 30sec) 'the push should complete'
success (job recv --tag $pull --timeout 30sec) 'the pull should complete'

# The directory is readable without the remote.
server stop $remote
assert equal (tg --url $other.url read $file) 'hello'
