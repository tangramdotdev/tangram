use ../../util/test.nu *

# Runner management enforces owner administration and supports exact-owner listing and token lifecycle operations.

let root_token = "root-token"
let local = server spawn --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let organization = tg --token $alice.token organization create any | from json

let alice_runner = tg --token $alice.token runner create --owner $alice.user.id | from json
let organization_runner = tg --token $alice.token runner create --owner any | from json
assert ($alice_runner.data.id | str starts-with "rnr_") "a runner should have a runner ID"
assert ($alice_runner.token.data.id | str starts-with "tok_") "the initial token should have a token ID"
assert equal $organization_runner.data.owner $organization.id

failure (tg --token $bob.token runner create --owner any | complete) "a non-admin should not create a runner for the organization"
failure (tg --token $alice.token runner create | complete) "only root should create a global runner"

let runners = tg --token $alice.token runner list | from json
assert equal ($runners | length) 1
assert equal $runners.0.id $alice_runner.data.id

# The literal owner named any is distinct from an unrestricted list.
failure (tg --token $alice.token runner list --any-owner | complete) "only root should list runners across owners"
failure (tg --token $root_token runner list --any-owner --owner any | complete) "the owner filters should be mutually exclusive"
let runners = tg --token $alice.token runner list --owner=any | from json
assert equal ($runners | length) 1
assert equal $runners.0.id $organization_runner.data.id

# Deleting a runner whose owner the caller may not administer fails as if the runner did not exist.
let outputs = [$alice_runner.data.id rnr_0006hb7qf6d5rcqcvbc17nk7hmcm] | each {|id|
	let output = tg --token $bob.token runner delete $id | complete
	$output | update stderr { str replace --all $id ID }
}
failure $outputs.0
assert equal $outputs.0 $outputs.1

let global_runner = tg --token $root_token runner create | from json
let runners = tg --token $root_token runner list | from json
assert equal ($runners | length) 1
assert equal $runners.0.id $global_runner.data.id
let runners = tg --token $root_token runner list --any-owner | from json
assert equal ($runners | length) 3

# Getting a runner returns its data to an admin of its owner only.
let got = tg --token $alice.token runner get $alice_runner.data.id | from json
assert equal $got.id $alice_runner.data.id
assert equal $got.owner $alice.user.id
let output = tg --token $bob.token runner get $alice_runner.data.id | complete
failure $output "a non-admin should not get the runner"
assert ($output.stderr | str contains "failed to find the runner") "a non-admin should not learn that the runner exists"

let created_token = tg --token $alice.token token create --principal $alice_runner.data.id | from json

# Getting a runner token returns its ID without its secret.
let got = tg --token $alice.token token get $created_token.data.id | from json
assert equal $got.id $created_token.data.id
assert not ("string" in ($got | columns)) "getting a runner token should not return its string"
failure (tg --token $bob.token token get $created_token.data.id | complete) "a non-admin should not get the runner token"
assert equal (tg --token $alice.token get $alice_runner.data.id --fields id --json | from json | get id) $alice_runner.data.id
assert equal (tg --token $alice.token get $created_token.data.id --raw | from json | get value.data) $got
failure (tg --token $bob.token token create --principal $alice_runner.data.id | complete)
failure (tg --token $bob.token token delete $created_token.data.id | complete)
assert equal $got.principal $alice_runner.data.id
let tokens = tg --token $alice.token token list --principal $alice_runner.data.id | from json
assert ($created_token.data.id in $tokens.id) "the created runner token should be listed"
tg --token $alice.token token delete $created_token.data.id
let tokens = tg --token $alice.token token list --principal $alice_runner.data.id | from json
assert not ($created_token.data.id in $tokens.id) "the deleted runner token should not be listed"

tg --token $alice.token runner delete $alice_runner.data.id
let runners = tg --token $alice.token runner list | from json
assert ($runners | is-empty) "the deleted runner should not be listed"
