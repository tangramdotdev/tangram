use ../../util/test.nu *
use ../../util/checkin.nu reference-access

# Checkin can use the graph permission of the caller for a pointer dependency with solving disabled.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	remotes: {}
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let eve = tg login --verbose --name eve | from json

let graph = (
	tg --token $alice.token put --no-tokens '
		tg.graph({
			"nodes": [
				{
					"kind": "file",
					"contents": tg.blob("pointer")
				}
			]
		})
	' | referent node
	| str trim
)
tg --token $alice.token index
tg --token $alice.token grant $bob.user.id object_subtree $graph | ignore

let reference = $'graph=($graph)&index=0&kind=file'
let dependencies = [$reference] | to json
let directory = artifact {
	input: (file --xattrs { "user.tangram.dependencies": $dependencies } pointer)
}
let path = $directory | path join input
let reference = tg --token $bob.token checkin --no-lock --root --no-solve $path | str trim
assert equal (reference-access $reference --token $bob.token) subtree "Bob should be able to read the pointer dependency"
assert equal (reference-access $reference --token $eve.token) none "Eve should receive no access through the reference"
