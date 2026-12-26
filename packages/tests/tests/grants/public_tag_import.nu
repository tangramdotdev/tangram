use ../../util/test.nu *

# Importing a public tag must work without a prior get of its target.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let lib = artifact { tangram.ts: 'export default () => "hello";' }
tg --token $alice.token tag lib $lib
tg --token $alice.token grant public tag_read lib
tg --token $token index

let path = artifact { tangram.ts: 'import lib from "lib"; export default async () => await tg.build(lib);' }
assert equal (tg --token $bob.token build $path | from json) "hello"
