use ../../util/test.nu *

# Bob can read his own object with Alice's sync token while her upload is paused.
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
let blob = tg --url $local.url put --no-tokens 'tg.blob("shared")' | referent node
tg --url $local.url index
let watch = checkpoint watch sync.get.store.object --url $remote.url --token $root --params { id: $blob }
let push = job spawn {
	let id = job id
	let output = tg --no-quiet --url $local.url push $blob o+e>| tee {
		lines | where {|line| $line =~ 'tokens\[remote\]' } | first
			| str trim | str replace --regex '^info ' '' | job send --tag $id 0
	} | complete
	$output | job send --tag $id 0
}
checkpoint wait $watch --timeout 10sec | ignore
let token = job recv --tag $push --timeout 10sec | referent tokens remote | where {|token|
	$token | token body | get -o sync | default '' | str starts-with 'syn_'
} | first
let referent = $'($blob)?tokens[local][0]=($token | url encode --all)'

# Bob independently stores the same blob and reads it before Alice's push resumes.
tg --url $remote.url --token $bob.token put --no-tokens 'tg.blob("shared")' | ignore
tg --url $remote.url --token $root index
assert equal (tg --url $remote.url --token $bob.token read $blob) 'shared'
assert equal (tg --url $remote.url --token $bob.token read $referent) 'shared'
checkpoint unwatch $watch
success (job recv --tag $push --timeout 10sec)
