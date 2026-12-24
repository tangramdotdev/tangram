use ../../util/test.nu *

# A server with a default remote manages groups, organizations, members, and secrets locally when the local location is selected.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}

# Create a group and an organization locally.
let team = tg group create --local team | from json
let member = tg group create --local member | from json
let organization = tg organization create --local acme | from json
assert equal (tg group get --local team | from json).id $team.id "the group should be created locally"
assert equal (tg organization get --local acme | from json).id $organization.id "the organization should be created locally"

# Add and remove a member of the group and the organization locally.
tg group members add --local team $member.id
assert ($member.id in (tg group members list --local team | from json)) "the member should be added to the group"
tg group members remove --local team $member.id
assert not ($member.id in (tg group members list --local team | from json)) "the member should be removed from the group"
tg organization members add --local acme $member.id
assert ($member.id in (tg organization members list --local acme | from json)) "the member should be added to the organization"
tg organization members remove --local acme $member.id
assert not ($member.id in (tg organization members list --local acme | from json)) "the member should be removed from the organization"

# Create, write, and read a secret locally.
"first" | tg secret create --local team/key | ignore
assert equal (tg secret read --local team/key) "first" "the secret should be created locally"
"second" | tg secret write --local team/key | ignore
assert equal (tg secret read --local team/key) "second" "the secret should be written locally"

# Delete the secret, the groups, and the organization locally.
tg secret delete --local team/key
failure (tg secret get --local team/key | complete) "the secret should be deleted locally"
tg group delete --local member
tg group delete --local team
tg organization delete --local acme
failure (tg group get --local team | complete) "the group should be deleted locally"
failure (tg organization get --local acme | complete) "the organization should be deleted locally"
