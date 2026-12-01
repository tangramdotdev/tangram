use ../../util/test.nu *

# Logging out removes the local token and revokes the server-side session.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
tg logout

assert equal (tg user whoami) 'anonymous' "logout should remove the local session"

assert equal (tg --token $alice.token user whoami) 'anonymous' "logout should revoke the session on the server"
