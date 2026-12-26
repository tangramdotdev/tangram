use ../../util/test.nu *

# A member who did not create an organization-owned sandbox loses get, list, and destroy on it once their membership is revoked, while its creator keeps access.

let local = server spawn --now '2026-01-01T00:00:00Z' --config { verification: { permissions: { searches: { unnamed: true }, cache: { ttl: 1, named_ttl: 1 } } }, authentication: { root: { token: (random chars) }, users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let carol = tg login --raw --name carol | from json
let eve = tg login --raw --name eve | from json

tg --token $alice.token organization create acme
tg --token $alice.token organization members add acme $bob.user.id
tg --token $alice.token organization members add acme $carol.user.id

let acme = tg --token $bob.token organization get acme | from json
let sandbox = tg --token $bob.token sandbox create --organization acme --no-network | referent node

let data = tg --token $bob.token sandbox get $sandbox | from json
assert equal $data.owner $acme.id "the sandbox should be owned by the organization"

# While Carol is a member, she can get, list, and (later) destroy the organization-owned sandbox, and Eve cannot.
success (tg --token $carol.token sandbox get $sandbox | complete) "Carol should get a sandbox owned by her organization"
let carol_list = tg --token $carol.token sandbox list --owner $acme.id | from json
assert (($carol_list | where id == $sandbox | is-empty) == false) "Carol should see the organization-owned sandbox while a member"
failure (tg --token $eve.token sandbox get $sandbox | complete) "Eve must not get a sandbox owned by an organization she is not in"

# Revoking Carol's and Bob's memberships removes their memberships and the auto-granted write on the organization.
tg --token $alice.token organization members remove acme $carol.user.id
advance_time $local 2sec
tg --token $alice.token organization members remove acme $bob.user.id
advance_time $local 2sec
tg index --database

failure (tg --token $carol.token sandbox get $sandbox | complete) "Carol must not get the sandbox after her membership is revoked"
let carol_list_after = tg --token $carol.token sandbox list --owner $acme.id | from json
assert ($carol_list_after | where id == $sandbox | is-empty) "Carol must not see the sandbox after her membership is revoked"
failure (tg --token $carol.token sandbox destroy $sandbox | complete) "Carol must not destroy the sandbox after her membership is revoked"

# Bob created the sandbox, so he keeps access after his membership is revoked.
success (tg --token $bob.token sandbox get $sandbox | complete) "Bob should still get the sandbox he created"

# Alice administers the organization, so her access is independent of Carol's membership.
success (tg --token $alice.token sandbox get $sandbox | complete) "Alice should still get the sandbox she administers via the organization"

tg --token $alice.token sandbox destroy $sandbox
