use ../../util/test.nu *

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
	verification: { permissions: { objects: false } },
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

# Alice shares a file ID with Bob. Her build remains private.
let path = artifact { tangram.ts: 'export default function () { return tg.file("hello"); }' }
let process = tg --token $alice.token build --detach $path | referent node
let file = (tg --token $alice.token wait $process | from json).output.value | referent node
assert equal (tg --token $bob.token cat $file) "hello"
failure (tg --token $bob.token get $process | complete)
