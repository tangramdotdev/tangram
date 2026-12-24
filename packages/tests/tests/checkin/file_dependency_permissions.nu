use ../../util/test.nu *

# Copying a checkout does not transfer access to its dependencies.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	remotes: { entries: {} }
	vfs: false
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let dependency = tg --token $alice.token put 'tg.directory({"library":tg.file("contents")})' | referent node
let source = 'tg.file({"contents":"wrapper","dependencies":{"DEPENDENCY":{"node":DEPENDENCY}}})'
	| str replace --all DEPENDENCY $dependency
let id = tg --token $alice.token put $source | referent node
tg index
let checkout = (mktemp --directory) | path join checkout
tg --token $alice.token checkout --dependencies=false $id --path $checkout | ignore

# Copy the wrapper and its dependency IDs.
let path = (mktemp --directory) | path join wrapper
open --raw $checkout | save $path
xattr_write user.tangram.dependencies ([$dependency] | to json --raw) $path

let output = tg --token $bob.token get $dependency | complete
failure $output

let output = tg --token $bob.token checkin $path | complete
failure $output
let output = tg --token $alice.token checkin $path | complete
success $output
assert equal ($output.stdout | referent node) $id
