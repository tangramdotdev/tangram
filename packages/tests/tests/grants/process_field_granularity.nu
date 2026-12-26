use ../../util/test.nu *
use ../../util/command.nu

# A grant on one process field confers only that field, leaving the process node and other fields masked.

let remote = server spawn --cloud --name remote --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }

let alice = tg --url $remote.url login --raw --name alice | from json
let eve = tg --url $remote.url login --raw --name eve | from json

let alice_local = server spawn --name alice-local --config {
	remotes: { entries: { default: { url: $remote.url, token: $alice.token } } },
}

# Alice builds a private process and pushes it with its command and output.
let path = artifact {
	tangram.ts: '
		export default function () {
			return tg.file("hello")
		}
	'
}
let parent = tg --url $alice_local.url build --detach $path | referent node
tg --url $alice_local.url wait $parent
tg --url $alice_local.url index
tg --url $alice_local.url push $parent --process-command-objects --process-log-objects
tg --url $remote.url index
let data = tg --url $alice_local.url get $parent | from json

# Alice grants Eve only the output field of the process subtree.
tg --url $remote.url --token $alice.token grant $eve.user.id process_subtree_output_objects $parent | ignore

# Eve can read the output object the grant covers.
let output = tg --url $remote.url --token $eve.token get $data.output.value | complete
success $output "Eve should read the granted output object."

# The process node is not covered by the output grant, so it stays masked.
let node = tg --url $remote.url --token $eve.token get $parent | complete
failure $node "the output grant should not confer the process node."

# The command object is a different field, so it stays masked.
let command = tg --url $remote.url --token $eve.token get (command module-input $data.command) | complete
failure $command "the output grant should not confer the command object."
