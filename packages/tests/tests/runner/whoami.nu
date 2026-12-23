use ../../util/test.nu *

# whoami prints the runner for a runner token, and prints anonymous once the token is deleted.

let root = random chars
let local = server spawn --config { authentication: { root: { token: $root }, users: { providers: { insecure: true } } } }
let runner = tg --token $root runner create | from json
assert equal (tg --token $runner.token.string whoami) $runner.data.id
let token = tg --token $root token create --principal $runner.data.id | from json
assert equal (tg --token $token.string whoami) $runner.data.id 'the runner token should authenticate as the runner'
tg --token $root token delete $token.data.id
assert equal (tg --token $token.string whoami) 'anonymous' 'the deleted runner token should be anonymous'
assert equal (tg --token $runner.token.string whoami) $runner.data.id "deleting another token should preserve the initial runner token"
