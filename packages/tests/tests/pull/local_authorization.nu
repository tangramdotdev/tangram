use ../../util/test.nu *

# A local pull requires access to the object.

let root_token = random chars
let local = server spawn --now 2026-01-01T00:00:00Z --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	object: { permission_ttl: 3600 },
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let object = tg --token $alice.token put 'tg.file("local private object")' | str trim
let id = $object | referent node
failure (tg --token $bob.token pull $id | complete)
tg --token $alice.token grant $bob.user.id object_subtree $id
tg index --database
let output = tg --no-quiet --token $bob.token pull $object | complete
success $output
assert equal ($output.stdout | referent node) $id
success (tg --token $bob.token get ($output.stdout | str trim) | complete)

# Also exercise a shallow local process pull.
let path = artifact { tangram.ts: 'export default () => "done";' }
let process = tg --token $alice.token spawn $path | referent node
tg --token $alice.token wait $process | ignore
tg index
success (tg --token $alice.token pull --no-process-error-objects --no-process-output-objects $process | complete) "the process should be stored and locally authorized"
let referent = $'($process)?location=local'
let output = tg --no-quiet --token $alice.token pull --local --no-process-error-objects --no-process-output-objects $referent | complete
success $output
assert equal ($output.stdout | referent node) $process
