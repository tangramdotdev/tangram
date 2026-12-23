use ../../util/test.nu *

# Push the process from A to B only after Alice grants Bob access on A.

def test [...args] {
	# Spawn remote A with authentication and remote B.
	let a = server spawn --cloud --name a --config { authentication: { users: { providers: { insecure: true } } } }
	let b = server spawn --cloud --name b

	# Alice builds a process that calls a child and pushes the whole tree privately to remote A.
	let alice = tg --url $a.url login --verbose --name alice | from json
	let alice_local = server spawn --name alice-local --config {
		remotes: { default: { token: $alice.token, url: $a.url } },
	}
	let path = artifact {
		tangram.ts: '
			export default async function () {
				return await tg.build(child)
			}

			export function child() {
				return tg.file("hello")
			}
		'
	}
	let parent = tg --url $alice_local.url build --no-tokens --detach $path | referent node
	tg --url $alice_local.url wait $parent
	tg --url $alice_local.url index
	let child = tg --url $alice_local.url process children $parent | from json | get 0 | get process | referent node
	tg --url $alice_local.url push $parent --process-children --process-command-objects --process-log-objects | ignore
	tg --url $a.url index

	# Spawn a local server that uses remote A as Bob.
	let bob = tg --url $a.url login --verbose --name bob | from json
	let local = server spawn --name local --config {
		remotes: {
			a: { token: $bob.token, url: $a.url },
			b: { url: $b.url },
		}
	}

	# Confirm that pushing the process before the grant fails.
	let output = tg --url $local.url push $parent --remote=b --process-children --process-command-objects --process-log-objects ...$args | complete
	failure $output "should fail to push the process before the grant"

	# Grant Bob access on A and retry the push.
	tg --url $a.url --token $alice.token grant $bob.user.id process_subtree,process_subtree_command_objects,process_subtree_error_objects,process_subtree_log_objects,process_subtree_output_objects $parent | ignore
	tg --url $a.url index
	let output = tg --url $local.url push $parent --remote=b --process-children --process-command-objects --process-log-objects ...$args | complete
	success $output "should push the process to remote B"

	# Confirm the process and its child are on remote B and match remote A.
	for process in [$parent $child] {
		let a_process = tg --url $a.url --token $alice.token process get --no-tokens $process | from json
		let b_process = tg --url $b.url process get --no-tokens $process | from json
		assert equal $b_process.command $a_process.command
		assert equal $b_process.output $a_process.output
	}
}

test "--eager"
test "--lazy"
