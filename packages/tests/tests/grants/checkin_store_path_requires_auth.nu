use ../../util/test.nu *

# A store path does not give its holder access to the artifact.

let dir = mktemp -d
let local = server spawn --directory $dir --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
let eve = tg login --verbose --name eve | from json

# Alice stores a private artifact; Eve cannot read it.
let secret = tg --token $alice.token put 'tg.file("topsecret-checkin")' | referent node
tg index
let before = tg --token $eve.token get $secret | complete
failure $before "Eve should not read Alice's private artifact before checkin."

# Recognizing an ID does not grant access to the artifact.
let path = $dir | path join store $secret
assert equal (tg --token $eve.token checkin $path | referent node) $secret
failure (tg --token $eve.token get $secret | complete) "Eve should not read Alice's file after checkin."
failure (tg --token $eve.token checkin --public $path | complete) "Eve should not publish Alice's file."
