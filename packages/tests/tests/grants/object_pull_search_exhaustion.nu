use ../../util/test.nu *

# Pulling an object whose permission search exhausts on the remote, when nothing else in the sync can authorize it, must report the exhaustion instead of reporting that the object is absent.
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

# Alice stores an object on the remote.
let object = tg --url $remote.url --token $alice.token put --no-tokens 'tg.blob("existing object")' | referent node
tg --url $remote.url index

# Bob pulls the object onto his own server.
let local = server spawn --name local --config {
	remotes: { default: { token: $bob.token, url: $remote.url } },
}
let output = tg --url $local.url pull $object | complete
failure $output 'a pull whose permission search exhausts should fail'
assert ($output.stderr | str contains 'permission search exhausted') 'the failure should report exhaustion'
assert not ($output.stderr | str contains 'failed to find the object') 'the failure should not report absence'
