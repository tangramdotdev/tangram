use ../../util/test.nu *

# A checkout path does not give another user access to a private file.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	remotes: {}
	vfs: false
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json

let id = tg --token $alice.token put 'tg.file("contents")' | referent node
tg index
let path = tg --token $alice.token checkout $id | str trim

# Bob cannot read Alice's private file by its ID.
let output = tg --token $bob.token get --bytes $id | complete
failure $output 'Bob should not be able to read the file'

# Recognizing the checkout ID does not grant Bob access to the file.
assert equal (tg --token $bob.token checkin $path | referent node) $id
failure (tg --token $bob.token get --bytes $id | complete) 'Bob should not be able to read the file after checkin'
let output = tg --token $alice.token checkin $path | complete
success $output
snapshot $output.stderr ''
assert equal ($output.stdout | referent node) $id
