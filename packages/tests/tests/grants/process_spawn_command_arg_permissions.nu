use ../../util/test.nu *

# An inline command needs access to both its executable and its input.

let root = random chars
let local = server spawn --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}

let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json

# Create two private inputs.
let producer = artifact {
	tangram.ts: '
		export default async function () {
			const executable = await tg.file("#!/bin/sh\nif [ \"$FAST\" = 1 ]; then exit 0; fi\nIFS= read -r input\n[ \"$input\" = \"input data\" ]", { executable: true });
			const stdin = await tg.blob("input data");
			await tg.Value.store([executable, stdin]);
			return {
				executable: { node: executable.id },
				stdin: { node: stdin.id },
			};
		}
	'
}
let inputs = tg --token $alice.token build $producer | from json
let executable_referent = $inputs.executable
let stdin_referent = $inputs.stdin
failure (tg --token $bob.token get $executable_referent.node | complete) 'Bob must not have a direct grant for the executable'

# Disable permission searches.
let config = $local.config | merge deep {
	verification: {
		permissions: {
			final: false
			initial: false
		}
	}
}
$config | to json | save --force $local.config_path
let server = $local | upsert config $config
let server = server restart $local

# Spawn inline commands directly so this authorization test does not depend on the Node.js client.
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
for mode in [none stdin executable both] {
 let reader = tg login --verbose --name $mode | from json
 if $mode in [executable both] {
  tg --token $root grant $reader.user.id object_subtree $executable_referent.node
 }
 if $mode in [stdin both] {
  tg --token $root grant $reader.user.id object_subtree $stdin_referent.node
 }
 tg --token $root index --database
 let headers = { Authorization: $'Bearer ($reader.token)', 'Content-Type': 'application/json' }
	let arg = {
		command: {
			node: {
				executable: { node: { artifact: $executable_referent.node } }
				stdin: { node: $stdin_referent.node }
			}
		}
		sandbox: { ttl: 0 }
		stdin: 'pipe'
		stdout: 'null'
		stderr: 'null'
	} | to json --raw
	let response = http post --full --allow-errors --raw --max-time 30sec --unix-socket $socket --headers $headers 'http://localhost/processes/spawn' $arg

	assert equal $response.status 200 'the spawn request must be accepted'
	assert (not ($response.body | str contains 'event: error')) 'the spawn must return a process'
	let output = $response.body | lines | where { $in starts-with 'data: ' } | last | str substring 6.. | from json
	let outcome = tg --token $reader.token wait $output.process | from json
	if $mode == both {
		assert equal $outcome.exit 0 'the authorized process must read its private stdin and finish successfully'
	} else {
		assert ($outcome.exit != 0) $'the inline command with grant mode ($mode) must not be authorized'
	}
}
