use ../../util/test.nu *

# Process grants retain command and output access after cached permissions expire.

let root_token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	indexer: { capture: { delegation_ttl: 60 } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
	sync: { permission_ttl: 60 }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let reader = tg login --raw --name reader | from json
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let directory = tg --token $alice.token put 'tg.directory({"file":tg.file("fast")})' | referent node
tg --token $root_token index
let source = '
	export function passthrough(directory: tg.Directory) {
		return directory;
	}
	export default function () {
		return tg.command(passthrough, tg.directory({ file: tg.file("fast") }));
	}
'
let module = artifact { tangram.ts: $source }
let command = tg --token $alice.token build $module | split row '?' | first
tg --token $root_token index
let command_object = tg --token $alice.token object children $command | from json | get 0 | split row '?' | first
failure (tg --token $bob.token get --bytes $command | complete)
tg --token $root_token grant $bob.user.id object_subtree $command
tg --token $root_token index --database

let arg = {
	cached: false
	command: $command
	sandbox: {}
	stderr: 'null'
	stdin: 'null'
	stdout: 'null'
} | to json --raw
let response = http post --raw --max-time 30sec --unix-socket $socket --headers { Accept: 'text/event-stream', 'Content-Type': application/json, Authorization: $'Bearer ($bob.token)' } 'http://localhost/processes/spawn' $arg
assert (not ($response | str contains 'event: error'))
let spawned = $response | lines | where { $in starts-with 'data: ' } | last | str substring 6.. | from json
let process = $spawned.process | split row '?' | first
let finished = timeout 30s tg --token $bob.token wait $process | from json
assert ($finished.exit == 0) ($finished | to json)
let output = $finished.output.value | split row '?' | first
assert equal $output $directory
tg --token $root_token index

# Expire cached permissions after granting access to the reader.
tg --token $bob.token grant $reader.user.id process_node_command_objects $process | ignore
tg --token $bob.token grant $reader.user.id process_node_output_objects $process | ignore
tg --token $root_token tag put retained $process
tg --token $root_token index --database
success (tg --token $reader.token get --bytes $command_object | complete) "the command aspect must expose the actual command input."
advance_time $local 2min
tg --token $root_token clean
success (tg --token $root_token get --bytes $command_object | complete) "the command input bytes must remain available after cleaning."
success (tg --token $reader.token get $output --depth inf | complete)
success (tg --token $reader.token get --bytes $command_object | complete)
