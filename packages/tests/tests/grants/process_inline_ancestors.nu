use ../../util/test.nu *

# The executable is a bare ID inside an inline command. Its path must come from the command's ancestors map.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { searches: false } }
}
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let alice = tg login --raw --name alice | from json
let root = tg --token $token put 'tg.directory({"bin":tg.directory({"run":tg.file({"contents":"#!/bin/sh\nexit 0\n","executable":true})})})' | referent node
let bin = tg --token $token object children $root | from json | first | referent node
let file = tg --token $token object children $bin | from json | first | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
tg --token $alice.token object get $root | ignore
failure (tg --token $alice.token object get $file | complete)

let arg = {
	cached: false
	command: { ancestors: { $file: [$bin] }, executable: { artifact: $file } }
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
