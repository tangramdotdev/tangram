use ../../util/test.nu *
use ../../util/vfs.nu

# A host checkout must let the VFS fetch a private child with the supplied remote authorization.
vfs skip_unless_supported
let remote = server spawn --name remote --config {
	authentication: { users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
	vfs: true
}
let path = artifact { tangram.ts: 'export default () => tg.directory({ child: tg.file("hello") });' }

let directory = tg build --remote $path
let checkout = tg checkout $directory
assert equal (open --raw ($checkout | path join child)) hello
