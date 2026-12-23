use ../../util/test.nu *

let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let reader = tg login --raw --name reader | from json
let module = artifact { tangram.ts: 'export default () => tg.directory({file: tg.file("result")});' }
let process = tg --token $token build --detach $module | referent node
let result = tg --token $token wait $process | from json
assert equal $result.exit 0
let directory = $result.output.value | referent node
let file = tg --token $token object children $directory | from json | first | referent node
tg --token $token grant $alice.user.id process_node_output_objects $process | ignore
tg --token $token grant $bob.user.id process_node_command_objects $process | ignore
tg --token $token index

# Exercise each process grant without reading the process or caching its output.
tg --token $alice.token grant $reader.user.id process_node_output_objects $process | ignore
tg --token $bob.token grant $reader.user.id process_node_command_objects $process | ignore
let reference = $'($file)?ancestors[0]=($process)&ancestors[1]=($directory)'
failure (tg --token $alice.token object get $file | complete)
failure (tg --token $bob.token object get $reference | complete)
success (tg --token $alice.token object get $reference | complete)
