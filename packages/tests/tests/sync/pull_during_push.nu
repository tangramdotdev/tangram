use ../../util/test.nu *

# A pull under the same principal waits for an unfinished push.

let root_token = random chars

# The remote stores one object per batch so that every object before the held blob is stored.
let store = { object_max_batch: 1 }
let remote = server spawn --cloud --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	sync: { get: { store: { lmdb: $store, memory: $store, scylla: $store } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let bob = tg --url $remote.url login --raw --name bob | from json
let alice_local = server spawn --name alice-local --config {
	remotes: { entries: { default: { url: $remote.url, token: $alice.token } } },
}
let other_local = server spawn --name other-local --config {
	remotes: { entries: { default: { url: $remote.url, token: $alice.token } } },
}

# Alice creates a directory whose file's blob is the last object the push sends.
let directory = tg --url $alice_local.url put 'tg.directory({ "hello.txt": tg.file("hello") })' | referent node
let blob = tg --url $alice_local.url put 'tg.blob("hello")' | referent node
tg --url $alice_local.url index

# Hold the blob's store write on the remote so the push stays open after the directory and the file are
# stored.
let blob_watch = (
	tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $blob } | to json)
	| from json
	| get watch
)

# Start the push.

let push = job spawn {
	let job_id = job id
	let output = tg --no-quiet --url $alice_local.url push $directory | complete
	$output | job send --tag $job_id 0
}
tg --url $remote.url --token $root_token checkpoint wait sync.get.store.object $blob_watch | ignore

# The directory and the file are stored on the remote while the blob is held.
let stored = tg --url $remote.url --token $root_token object get $directory | complete
success $stored "the directory should be stored on the remote while the blob is held"

# Alice pulls from another client while the push is held.
let pull = job spawn {
	let job_id = job id
	let output = tg --url $other_local.url pull $directory | complete
	$output | job send --tag $job_id 0
}

# The pull waits for the blob rather than finishing without it.
let output = try { job recv --tag $pull --timeout 3sec } catch { null }
if $output != null {
	error make { msg: $"the pull should wait while the push is held: ($output)" }
}

# Release the blob so the push completes.
tg --url $remote.url --token $root_token checkpoint continue sync.get.store.object $blob_watch 0
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $blob_watch
let output = job recv --tag $push --timeout 30sec
success $output "the push should complete after the blob is released"

# The pull completes with the whole directory.
let output = job recv --tag $pull --timeout 30sec
success $output "the pull should complete after the push finishes"
let file = tg --url $other_local.url object children $directory | from json | get 0
let output = tg --url $other_local.url read $file | complete
success $output "Bob should read the pulled file"
snapshot ($output.stdout | str trim) 'hello'
