use ../../util/test.nu *

# A finished empty-log process has a null log and authorizes log reads using the caller's process tokens.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let eve = tg login --verbose --name eve | from json

let path = artifact { tangram.ts: 'export default function () {}' }
let referent = tg --token $alice.token build --detach $path
let process = $referent | referent node
tg --token $alice.token wait $process | ignore
tg --token $alice.token index

let data = tg --token $alice.token get --no-tokens $process | from json
assert equal $data.log? null

# Eve cannot read the log without a grant or token.
let denied = tg --token $eve.token log $process | complete
failure $denied "Eve should not read Alice's empty process log without authorization"

# Eve can read the empty log with the process token from Alice's build referent.
let allowed = timeout 10s tg --token $eve.token log --no-timeout $referent | complete
success $allowed "a process token must authorize reading a finished empty log"
assert equal $allowed.stdout ""
assert equal $allowed.stderr ""
