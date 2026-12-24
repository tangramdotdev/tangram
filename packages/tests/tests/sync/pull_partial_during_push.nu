use ../../util/test.nu *

# A pull under the same principal waits for an unfinished push.

let root_token = random chars
# The remote stores one object per batch so that the hold on the blob leaves the file stored.
let store = { object_max_batch: 1 }
let remote = server spawn --cloud --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	sync: { get: { store: { lmdb: $store, memory: $store, scylla: $store } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let alice_local = server spawn --name alice-local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let bob = tg --url $remote.url login --raw --name bob | from json
let other_local = server spawn --name other-local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Alice has the directory and its file. The other client has the directory but not the file.
let directory = tg --url $alice_local.url put 'tg.directory({ "file": tg.file("hello") })' | referent node
let file = tg --url $alice_local.url put 'tg.file("hello")' | referent node
let blob = tg --url $alice_local.url put 'tg.blob("hello")' | referent node
let script = 'tg.directory({ "file": ' + $file + ' })'
let output = tg --url $other_local.url put $script | referent node
assert equal $output $directory "bob should have the same directory"
failure (tg --url $other_local.url get --local $file | complete) "bob should not have the file"

# Hold the blob's store write on the remote so that alice's push stays open.
let watch = (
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
let output = tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.get.store.object $watch | complete
success $output "alice's push should reach the blob"

# Alice pulls from another client. The pull requests the file and waits for the blob.
let pull = job spawn {
	let job_id = job id
	let output = tg --url $other_local.url pull $directory | complete
	$output | job send --tag $job_id 0
}
let output = try { job recv --tag $pull --timeout 5sec } catch { null }
if $output != null {
	error make { msg: $"the pull should wait while the push is held: ($output)" }
}

# Release the blob. Both the push and the pull complete.
tg --url $remote.url --token $root_token checkpoint continue sync.get.store.object $watch 0
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $watch
success (job recv --tag $push --timeout 30sec) "alice's push should complete"
success (job recv --tag $pull --timeout 30sec) "bob's pull should complete"
let output = tg --url $other_local.url get --local $file | complete
success $output "bob should have the file"
