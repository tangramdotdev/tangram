use ../../util/test.nu *

# whoami prints the runner for a runner token, and prints anonymous once the token is deleted.

let root = random chars
let local = server spawn --config { authentication: { root: { token: $root }, users: { providers: { insecure: true } } } }
let runner = tg --token $root runner create | from json
let token = tg --token $root runner token create $runner.data.id | from json
assert equal (tg --token $token.token whoami) $runner.data.id 'the runner token should authenticate as the runner'
tg --token $root runner token delete $runner.data.id $token.id
assert equal (tg --token $token.token whoami) 'anonymous' 'the deleted runner token should be anonymous'
