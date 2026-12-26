use ../../util/test.nu *

# A client gets the same answer for an exhausted permission search as for a rejected one.
let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	verification: {
		permissions: {
			searches: {
				unnamed: {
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
	}
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let object = tg --token $alice.token put 'tg.blob("existing object")' | referent node
tg --token $alice.token index
let output = tg --token $bob.token object get --bytes $object | complete
failure $output 'a required permission search without a proof should fail'
assert ($output.stderr | str contains 'failed to find the object, or to prove permission to it') 'the failure should not claim that the object is absent'
assert not ($output.stderr | str contains 'exhausted') 'the failure should not reveal that the search was exhausted'
server stop $local
