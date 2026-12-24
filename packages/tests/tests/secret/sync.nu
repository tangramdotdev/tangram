use ../../util/test.nu *

# Secrets are pushed and pulled via sync with their IDs preserved, re-encrypted with the destination's key, guarded against overwriting different values without --force, rejected with --public, and authorized before checking existing values.

let keys = mktemp -d
(0..31 | each { 'aa' } | str join) | save ($keys | path join a)
(0..31 | each { 'bb' } | str join) | save ($keys | path join b)

let remote = server spawn --name remote --config {
	authentication: { users: { providers: { insecure: true } } },
	secrets: { keys: [{ id: a, path: ($keys | path join a) }] },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let bob = tg --url $remote.url login --raw --name bob | from json

let alice_local = server spawn --name alice-local --config {
	remotes: { entries: { default: { url: $remote.url, token: $alice.token } } },
	secrets: { keys: [{ id: b, path: ($keys | path join b) }] },
}
let bob_local = server spawn --name bob-local --config {
	remotes: { entries: { default: { url: $remote.url, token: $bob.token } } },
}

# Create a local group and secret and push the secret to the remote.
tg --url $alice_local.url group create --local team
"first" | tg --url $alice_local.url secret create --local team/key | ignore
let local_data = tg --url $alice_local.url secret get --local team/key | from json

tg --url $alice_local.url push team/key
let remote_data = tg --url $remote.url --token $alice.token secret get team/key | from json
assert equal $remote_data.id $local_data.id "pushing a secret should preserve its id"
assert equal (tg --url $remote.url --token $alice.token secret read team/key) "first" "the remote should decrypt the re-sealed secret"
failure (tg --url $remote.url --token $bob.token secret read team/key | complete) "another user should not read a pushed secret"

# Pushing the same value again without --force is idempotent.
success (tg --url $alice_local.url push team/key | complete) "pushing an unchanged secret without --force should succeed"

# Pushing a secret with --public fails.
failure (tg --url $alice_local.url push --public team/key | complete) "pushing a secret with --public should fail"

# Pushing a changed value requires --force.
"second" | tg --url $alice_local.url secret write --local team/key | ignore
failure (tg --url $alice_local.url push team/key | complete) "pushing a different secret value without --force should fail"
assert equal (tg --url $remote.url --token $alice.token secret read team/key) "first" "a failed push should leave the remote value unchanged"
tg --url $alice_local.url push --force team/key
assert equal (tg --url $remote.url --token $alice.token secret read team/key) "second" "pushing with --force should update the remote value"

# An unauthorized user cannot probe or overwrite a secret on the remote.
tg --url $bob_local.url group create --local team
"wrong" | tg --url $bob_local.url secret create --local team/key | ignore
let bob_push = tg --url $bob_local.url push team/key | complete
failure $bob_push "an unauthorized user should not push a secret"
assert ($bob_push.stderr !~ "different value") "an unauthorized push should not reveal whether the value differs"

# Pulling a secret and pulling group children transfers secrets with their IDs preserved.
"from-remote" | tg --url $remote.url --token $alice.token secret create team/other | ignore
let remote_other = tg --url $remote.url --token $alice.token secret get team/other | from json
tg --url $alice_local.url pull --group-children team
let local_other = tg --url $alice_local.url secret get --local team/other | from json
assert equal $local_other.id $remote_other.id "pulling group children should transfer secrets with their ids"
assert equal (tg --url $alice_local.url secret read --local team/other) "from-remote" "the local server should read the pulled secret"

# Pushing and pulling a top-level secret works without a parent.
"top-value" | tg --url $alice_local.url secret create --local top | ignore
let local_top = tg --url $alice_local.url secret get --local top | from json
tg --url $alice_local.url push top
let remote_top = tg --url $remote.url --token $alice.token secret get top | from json
assert equal $remote_top.id $local_top.id "pushing a top-level secret should preserve its id"
assert equal (tg --url $remote.url --token $alice.token secret read top) "top-value" "the remote should read the top-level secret"

"remote-top" | tg --url $remote.url --token $alice.token secret create top2 | ignore
let remote_top2 = tg --url $remote.url --token $alice.token secret get top2 | from json
tg --url $alice_local.url pull top2
let local_top2 = tg --url $alice_local.url secret get --local top2 | from json
assert equal $local_top2.id $remote_top2.id "pulling a top-level secret should preserve its id"
assert equal (tg --url $alice_local.url secret read --local top2) "remote-top" "the local server should read the pulled top-level secret"
