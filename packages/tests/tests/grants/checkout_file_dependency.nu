use ../../util/test.nu *

# Copying a file makes its direct dependency readable by the caller without a permission search.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
	vfs: false
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let entry = tg --token $token put 'tg.file("contents")' | referent node
let directory = tg --token $token put (['tg.directory({"entry":' $entry '})'] | str join) | referent node
let file = tg --token $token put (['tg.file({"contents":"program","dependencies":{"lib":{"node":' $directory '}}})'] | str join) | referent node
tg --token $token grant $alice.user.id object_subtree $file | ignore
tg --token $token index

failure (tg --token $alice.token object get $directory | complete)
let path = mktemp --directory | path join program
tg --token $alice.token checkout --dependencies=false --no-lock --path $path $file | ignore
assert equal (open --raw $path) 'program'
failure (tg --token $bob.token object get $directory | complete)
failure (tg --token $alice.token object get $entry | complete)
success (tg --token $alice.token object get $directory | complete)
success (tg --token $alice.token object get $entry | complete)
