use ../../util/test.nu *

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
	verification: { permissions: { processes: false } },
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

let path = artifact { tangram.ts: 'export default function () { return tg.file("hello"); }' }
let process = tg --token $alice.token build --detach $path | referent node
let file = (tg --token $alice.token wait $process | from json).output.value | referent node
failure (tg --token $bob.token cat $file | complete)
success (tg --token $bob.token get $process | complete)
failure (tg --token $bob.token cat $file | complete) "the output file must remain private"
success (tg --token $bob.token wait $process | complete)
failure (tg --token $bob.token cat $file | complete)

# Alice can still share the output through the process.
tg --token $alice.token grant $bob.user.id process_node_output_objects $process
success (tg --token $bob.token get $process | complete)
assert equal (tg --token $bob.token cat $file) "hello"
