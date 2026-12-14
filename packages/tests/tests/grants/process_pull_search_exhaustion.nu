use ../../util/test.nu *

# Pulling a process whose permission search exhausts on the remote must report the exhaustion instead of reporting that the process is absent.
let remote = server spawn --cloud --name remote --config {
	authentication: { users: { providers: { insecure: true } } }
	verification: {
		permissions: {
			initial: {
				ancestor: { max_edges: 0, max_nodes: 0 }
				descendant: { max_edges: 0, max_nodes: 0 }
			}
			final: {
				ancestor: { max_edges: 0, max_nodes: 0 }
				descendant: { max_edges: 0, max_nodes: 0 }
			}
		}
	}
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let bob = tg --url $remote.url login --verbose --name bob | from json

# Alice builds a process and pushes it to the remote.
let alice_local = server spawn --name alice-local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}
let path = artifact { tangram.ts: 'export default function () { return 5; }' }
let process = tg --url $alice_local.url build --no-tokens --detach $path | referent node
tg --url $alice_local.url wait $process
tg --url $alice_local.url index
tg --url $alice_local.url push $process
tg --url $remote.url index

# Bob pulls the process onto his own server.
let bob_local = server spawn --name bob-local --config {
	remotes: { default: { token: $bob.token, url: $remote.url } },
}
let output = tg --url $bob_local.url pull $process | complete
failure $output 'a pull whose permission search exhausts should fail'
assert ($output.stderr | str contains 'permission search exhausted') 'the failure should report exhaustion'
assert not ($output.stderr | str contains 'failed to find') 'the failure should not report absence'
