use ../../util/test.nu *

# Caching a remote directory must still allow a deeper read without a permission search.
let remote = server spawn --name remote --config {
	authentication: { users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } }
}
let path = artifact { tangram.ts: 'export default () => tg.directory({ lib: tg.directory({}) });' }

let a = tg build --remote $path
tg get $a
tg get --depth 2 $a
