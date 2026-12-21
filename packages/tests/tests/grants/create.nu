use ../../util/test.nu *

# Creating a grant returns the grant record and lists it on the resource.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

tg --token $alice.token group create team

let grant = tg --token $alice.token grant $bob.user.id read team | from json
assert ($grant.permissions == { kind: group, value: [read] }) "the grant should record the permissions"
assert ($grant.subject == $bob.user.id) "the grant should record the subject"

let response = tg --token $alice.token grant get $grant.id --raw | from json
assert equal $response.data $grant
failure (tg --token $alice.token grant get $grant.id --raw --fields subject,id | complete)
let grants = tg --token $alice.token grant list --resource team --all-columns | from json
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [read] } }) "the grant should be listed on the resource"

let grant = tg --token $alice.token grant $bob.user.id write team | from json
assert ($grant.permissions == { kind: group, value: [read write] }) "granting another permission should update the creator's grant"

let grants = tg --token $alice.token grant list --resource team --all-columns | from json
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [read write] } }) "the updated grant should be listed as a permission set"
