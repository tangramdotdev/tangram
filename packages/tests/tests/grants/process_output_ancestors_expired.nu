use ../../util/test.nu *

# Verify the process and the supplied path after the output permissions expire.
let token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let reader = tg login --raw --name reader | from json
tg --token $alice.token group create team
tg --token $alice.token grant $reader.user.id read team
let module = artifact { tangram.ts: 'export default () => tg.directory({file: tg.file("result")});' }
let process = tg --token $alice.token build --detach --group team $module | referent node
let directory = (tg --token $alice.token wait $process | from json).output.value | referent node
let file = tg --token $token object children $directory | from json | first | referent node
tg --token $token grant $bob.user.id process_node_command_objects $process | ignore
tg --token $token index --capture
advance_time $local 2hr

# Require the correct process field and every edge in the path.
let reference = $'($file)?ancestors[0]=($process)&ancestors[1]=($directory)'
failure (tg --token $bob.token object get $reference | complete)
failure (tg --token $alice.token object get $'($file)?ancestors[0]=($process)' | complete)
success (tg --token $alice.token object get $reference | complete)
success (tg --token $reader.token object get $reference | complete)
