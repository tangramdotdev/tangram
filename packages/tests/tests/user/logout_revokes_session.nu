use ../../util/test.nu *

# Logging out removes the local token and revokes the server-side session.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let api = tg token create --fields string,id --json | from json
assert equal ($api | columns) [string id]
assert equal (tg --token $api.string whoami) $alice.user.id
tg logout

assert equal (tg whoami) 'anonymous' "logout should remove the local session"

assert equal (tg --token $alice.token whoami) 'anonymous' "logout should revoke the session on the server"
assert equal (tg --token $api.string whoami) $alice.user.id "logging out should preserve the API token"
