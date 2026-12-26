use ../../util/test.nu *

# Revoking the write grant on the owning group removes a non-member's access to the group-owned sandbox.

let local = server spawn --now '2026-01-01T00:00:00Z' --config { verification: { permissions: { searches: { unnamed: true }, cache: { ttl: 1, named_ttl: 1 } } }, authentication: { root: { token: (random chars) }, users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let carol = tg login --raw --name carol | from json

tg --token $alice.token group create team
let team = tg --token $alice.token group get team | from json
tg --token $alice.token grant $bob.user.id write team
let sandbox = tg --token $bob.token sandbox create --group team --no-network | referent node

tg --token $alice.token grant $carol.user.id write team
success (tg --token $carol.token sandbox get $sandbox | complete) "Carol should get the sandbox while she has write on the team"

# Carol is not a member, so revoking her write grant leaves no access path.
tg --token $alice.token revoke $carol.user.id write team
advance_time $local 2sec
tg --token $alice.token index --database
failure (tg --token $carol.token sandbox get $sandbox | complete) "Carol must not get the sandbox after her write grant is revoked"
let carol_list = tg --token $carol.token sandbox list --owner $team.id | from json
assert ($carol_list | where id == $sandbox | is-empty) "Carol must not see the sandbox after her write grant is revoked"

tg --token $bob.token sandbox destroy $sandbox
