use ../../util/test.nu *

# A checkout belongs to the principal who checked in the file, including after destructive checkin.

# Compare identical files in separate stores so neither checkin reuses the other checkout.
let local_ordinary = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	vfs: false
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let ordinary_id = tg --token $alice.token checkin --no-ignore (artifact 'hello') | referent node
let checkout = tg --token $alice.token checkout $ordinary_id | str trim
assert equal (tg --token $bob.token checkin $checkout | referent node) $ordinary_id
failure (tg --token $bob.token get --bytes $ordinary_id | complete)
assert equal (tg --token $alice.token checkin $checkout | referent node) $ordinary_id
server stop $local_ordinary

# The collection of a process's output checks it in destructively, which must also authorize the checkout.
let local_destructive = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	vfs: false
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let destructive_id = tg --token $alice.token build --executable /bin/sh -- -c 'printf hello > "$TANGRAM_OUTPUT"' | referent node
assert equal $destructive_id $ordinary_id
let checkout = tg --token $alice.token checkout $destructive_id | str trim
assert equal (tg --token $bob.token checkin $checkout | referent node) $destructive_id
failure (tg --token $bob.token get --bytes $destructive_id | complete)
assert equal (tg --token $alice.token checkin $checkout | referent node) $destructive_id

# Reusing the cached file must retain its authorization.
assert equal (tg --token $alice.token checkout $destructive_id | str trim) $checkout
assert equal (tg --token $bob.token checkin $checkout | referent node) $destructive_id
failure (tg --token $bob.token get --bytes $destructive_id | complete)
assert equal (tg --token $alice.token checkin $checkout | referent node) $destructive_id
server stop $local_destructive
