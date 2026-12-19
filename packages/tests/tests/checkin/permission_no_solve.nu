use ../../util/test.nu *
use ../../util/checkin.nu reference-access

# Checkin with solving disabled can use a direct grant on an explicit dependency.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	remotes: {}
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json

let dependency = tg --token $alice.token put --no-tokens 'tg.directory({ "value": tg.file("no solve") })' | referent node
tg --token $alice.token index
tg --token $alice.token grant $bob.user.id object_subtree $dependency | ignore

let dependencies = [$dependency] | to json
let directory = artifact {
	input: (file --xattrs { "user.tangram.dependencies": $dependencies } no-solve)
}
let path = $directory | path join input
let reference = tg --token $bob.token checkin --no-lock --root --no-solve $path | str trim
assert equal (reference-access $reference --token $bob.token) subtree "Bob should be able to read the file and its dependency"
