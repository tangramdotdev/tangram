use ../../util/test.nu *
use ../../util/vfs.nu

# Read a private child through the VFS after the directory bytes have been cached locally.
vfs skip_unless_supported
let remote = server spawn --name remote --config {
	authentication: { users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } }
	vfs: true
}
let path = artifact { tangram.ts: 'export default () => tg.directory({ child: tg.file("hello") });' }

let directory = tg build --remote $path
tg get $directory
tg index
let checkout = tg checkout $directory
assert equal (open --raw ($checkout | path join child)) hello
