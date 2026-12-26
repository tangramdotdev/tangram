use ../../util/test.nu *

# A capture write prepared before deletion must not restore a deleted tag's target permissions.

let root_token = random chars
let local = server spawn --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let carol = tg login --raw --name carol | from json
let missing = 'fil_010000000000000000000000000000000000000000000000000000'
let expression = 'tg.file({"contents":"deleted","dependencies":{"missing":{"node":MISSING}}})'
	| str replace MISSING $missing
let target = tg --token $alice.token put $expression | referent node
tg --token $root_token index

let params = { resource: $target } | to json --raw
let advance = tg --token $root_token checkpoint watch capture.advance --params $params | from json | get watch
let advanced = tg --token $root_token checkpoint watch capture.advanced --params $params | from json | get watch
tg --token $alice.token tag put deleting $target --public
tg --token $root_token index --database
tg --token $root_token checkpoint wait --timeout 30s capture.advance $advance | ignore
success (tg --token $bob.token get $target | complete)

# Check deletion as a new user with no cached access.
tg --token $alice.token tag delete deleting | ignore
tg --token $root_token index --database
failure (tg --token $carol.token get $target | complete)
tg --token $root_token checkpoint continue capture.advance $advance 0
tg --token $root_token checkpoint wait --timeout 30s capture.advanced $advanced | ignore
tg --token $root_token checkpoint unwatch capture.advance $advance
tg --token $root_token checkpoint unwatch capture.advanced $advanced

failure (tg --token $carol.token get $target | complete)
failure (tg --token $bob.token tag get deleting | complete) "the tag must remain deleted."
