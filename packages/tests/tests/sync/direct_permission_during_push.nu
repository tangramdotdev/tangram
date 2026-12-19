use ../../util/test.nu *

# Bob can read his own object while Alice's upload is paused.
let root = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } },
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let bob = tg --url $remote.url login --verbose --name bob | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}

# Pause Alice's push before it proves her permission on the blob.
let blob = tg --url $local.url put 'tg.blob("shared")' | referent node
tg --url $local.url index
let watch = checkpoint watch sync.get.store.object --url $remote.url --token $root --params { id: $blob }
let push = job spawn {
	let id = job id
	let output = tg --url $local.url push $blob | complete
	$output | job send --tag $id 0
}
checkpoint wait $watch --timeout 10sec | ignore

# Bob independently stores the same blob and reads it before Alice's push resumes.
tg --url $remote.url --token $bob.token put 'tg.blob("shared")' | ignore
tg --url $remote.url --token $root index
assert equal (tg --url $remote.url --token $bob.token read $blob) 'shared'
checkpoint unwatch $watch
success (job recv --tag $push --timeout 10sec)
