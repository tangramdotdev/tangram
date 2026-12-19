use ../../util/test.nu *

# A finished empty log still requires read access.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let eve = tg login --verbose --name eve | from json

let path = artifact { tangram.ts: 'export default function () {}' }
let referent = tg --token $alice.token build --detach $path
let process = $referent | referent node
tg --token $alice.token wait $process | ignore
tg --token $alice.token index

let data = tg --token $alice.token get $process | from json
assert equal $data.log? null

let denied = tg --token $eve.token log $process | complete
failure $denied "Eve should not read Alice's empty process log without authorization"

tg --token $alice.token grant $eve.user.id process_node,process_node_log_objects $process
tg index --database
let allowed = timeout 10s tg --token $eve.token log --no-timeout $referent | complete
success $allowed
assert equal $allowed.stdout ""
assert equal $allowed.stderr ""
