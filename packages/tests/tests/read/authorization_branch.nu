use ../../util/test.nu *

# Reading a nested blob warms each branch without a permission search.

let root = random chars
let local = server spawn --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	verification: { permissions: { final: false, initial: false } }
}
let bob = tg login --verbose --name bob | from json
let module = artifact {
	tangram.ts: '
		export default () => tg.Blob.branch(tg.Blob.branch("a", "b"), tg.Blob.branch("c", "d"));
	'
}
let blob = tg --token $root build $module | str trim | split row '?' | first
failure (tg --token $bob.token read $blob | complete)
tg --token $root grant $bob.user.id object_subtree $blob
tg --token $root index
let output = tg --token $bob.token read $blob | complete
success $output
assert equal $output.stdout 'abcd'
