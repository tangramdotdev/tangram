use ../../util/test.nu *

# A user can create, list, use, and delete API tokens.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let created = tg --token $alice.token token create | from json
assert ($created.data.id | str starts-with "tok_") "a token should have a token ID"
assert (($created.string | str length) > 0) "the token string should be returned on creation"

# Getting a token returns its ID without its secret, and only to its user.
let got = tg --token $alice.token token get $created.data.id | from json
assert equal $got.id $created.data.id
assert equal $got.principal $alice.user.id
assert equal (tg --token $alice.token get $created.data.id --raw | from json | get value.data) $got
failure (tg --token $bob.token get $created.data.id --raw | complete)
failure (tg --token $bob.token token create --principal $alice.user.id | complete)
failure (tg --token $bob.token token delete $created.data.id | complete)
assert not ("string" in ($got | columns)) "getting a token should not return its string"
failure (tg --token $bob.token token get $created.data.id | complete) "another user must not get the token"

assert equal (tg --token $created.string whoami) $alice.user.id

let tokens = tg --token $alice.token token list | from json
assert ($created.data.id in $tokens.id) "the created token should be listed"
let tokens = tg --token $alice.token token list --all-columns | from json
assert not ("string" in ($tokens | columns)) "token strings should not be listed"

tg --token $alice.token token delete $created.data.id
let tokens = tg --token $alice.token token list | from json
assert not ($created.data.id in $tokens.id) "the deleted token should not be listed"
assert equal (tg --token $created.string whoami) 'anonymous' "the deleted token should be revoked"
