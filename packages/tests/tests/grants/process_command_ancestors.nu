use ../../util/test.nu *

# A stored command is a dependency of a file whose subtree permission is cached.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { searches: false } }
}
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let alice = tg login --raw --name alice | from json
let module = artifact { tangram.ts: 'export function run() { return 42; } export default () => tg.command(run);' }
let command = tg --token $token build $module | from json
let expression = 'tg.directory({"file":tg.file({"contents":"capture","dependencies":{"run":{"node":COMMAND}}})})' | str replace COMMAND $command
let root = tg --token $token put $expression | referent node
let file = tg --token $token object children $root | from json | first | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
tg --token $alice.token object get $root | ignore
failure (tg --token $alice.token object get $command | complete)

# Spawn by ID without first fetching the command as Alice.
let arg = {
	cached: false
	command: { node: $command, ancestors: [$file] }
	sandbox: {}
	stderr: 'null'
	stdin: 'null'
	stdout: 'null'
} | to json --raw
let headers = { Accept: 'text/event-stream', Authorization: $'Bearer ($alice.token)', 'Content-Type': 'application/json' }
let response = http post --raw --max-time 30sec --unix-socket $socket --headers $headers 'http://localhost/processes/spawn' $arg
assert (not ($response | str contains 'event: error')) $response
let spawned = $response | lines | where { $in starts-with 'data: ' } | last | str substring 6.. | from json
let outcome = tg --token $alice.token wait $spawned.process | from json
assert equal $outcome.exit 0
assert equal $outcome.output 42
