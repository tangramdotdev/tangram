use ../../util/test.nu *

# Creating, reading, or writing a secret requires permission on the secret, which a grant on its parent group gives.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
tg --token $alice.token group create team
"value" | tg --token $alice.token secret create team/key | ignore

failure ("value" | tg --token $bob.token secret create team/other | complete) "creating a secret should require write on the parent"
failure (tg --token $bob.token secret read team/key | complete) "reading a secret should require read"
failure ("other" | tg --token $bob.token secret write team/key | complete) "writing a secret should require write"

tg --token $alice.token grant $bob.user.id read team
assert equal (tg --token $bob.token secret read team/key) "value" "a grant of read on the group should allow reading the secret"
failure ("other" | tg --token $bob.token secret write team/key | complete) "a grant of read should not allow writing the secret"

failure ("value" | tg --token $alice.token secret create key | complete) "a secret must have a parent"
failure (0x[ff fe] | tg --token $alice.token secret create team/binary | complete) "a value that is not valid UTF-8 should be rejected"
