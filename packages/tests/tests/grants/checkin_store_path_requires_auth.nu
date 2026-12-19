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
failure $before "Eve should not read Alice's private artifact before the exploit."

# Eve cannot check in Alice's private file.
let exploit = tg --token $eve.token checkin $"($dir)/store/($secret)" | complete
failure $exploit "Eve must not check in an artifact she cannot read."
