use ../../util/test.nu *

# Create the named nodes and memberships in the shared database.
let instance = instance --cloud --primary-region west --regions [{ name: west } { name: east }] --config {
	authentication: { users: { providers: { insecure: true } } }
}
let west = server spawn --instance $instance --region west --name west --url (instance region url $instance west)
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let organization = tg --token $alice.token organization create acme | from json
tg --token $alice.token organization members add acme $bob.user.id
tg --token $alice.token group create team
tg --token $alice.token group members add team $bob.user.id
tg index

# Read through west while selecting east.
let east = server spawn --instance $instance --region east --name east --url (instance region url $instance east)

assert equal (tg --url $west.url --token $alice.token user get --location 'local(east)' alice | from json | get id) $alice.user.id
assert equal (tg --url $west.url --token $alice.token organization get --location 'local(east)' acme | from json | get id) $organization.id
assert ($bob.user.id in (tg --url $west.url --token $alice.token organization members list --location 'local(east)' acme | from json))
assert equal (tg --url $west.url --token $alice.token group members list --location 'local(east)' team | from json) [$bob.user.id]

# A read pinned to east must fail even though west can serve the same data.
server stop $east
failure (tg --url $west.url --token $alice.token user get --location 'local(east)' alice | complete)
failure (tg --url $west.url --token $alice.token organization get --location 'local(east)' acme | complete)
failure (tg --url $west.url --token $alice.token organization members list --location 'local(east)' acme | complete)
failure (tg --url $west.url --token $alice.token group members list --location 'local(east)' team | complete)
assert equal (tg --url $west.url --token $alice.token organization get --location 'local(west)' acme | from json | get id) $organization.id
