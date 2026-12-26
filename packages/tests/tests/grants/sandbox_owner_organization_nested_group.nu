use ../../util/test.nu *

# A member of a group that belongs to an organization can access an organization-owned sandbox, and loses access when the group is removed from the organization.

let local = server spawn --now '2026-01-01T00:00:00Z' --config { verification: { permissions: { searches: { unnamed: true }, cache: { ttl: 1, named_ttl: 1 } } }, authentication: { root: { token: (random chars) }, users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

tg --token $alice.token organization create acme
tg --token $alice.token group create team
tg --token $alice.token group members add team $bob.user.id

let team = tg --token $alice.token group get team | from json
tg --token $alice.token organization members add acme $team.id

let sandbox = tg --token $alice.token sandbox create --organization acme --no-network | referent node

# Bob is a member of the team, and the team belongs to the organization, so he reaches the organization-owned sandbox transitively.
success (tg --token $bob.token sandbox get $sandbox | complete) "a member of a group in the organization should reach the organization-owned sandbox"

# Removing the team from the organization revokes Bob's transitive access.
tg --token $alice.token organization members remove acme $team.id
advance_time $local 2sec
tg index --database
failure (tg --token $bob.token sandbox get $sandbox | complete) "a member must lose access once their group is removed from the organization"

tg --token $alice.token sandbox destroy $sandbox
