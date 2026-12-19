use ../../util/test.nu *

# Creating a grant returns the grant record and lists it on the resource.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json

tg --token $alice.token group create team

let grant = tg --token $alice.token grant $bob.user.id read team | from json
assert ($grant.permissions == { kind: group, value: [read] }) "the grant should record the permissions"
assert ($grant.subject == $bob.user.id) "the grant should record the subject"

let projected = tg --token $alice.token grant get $grant.id --verbose --fields subject,id | from json
assert equal ($projected.data | columns) [subject id]
assert equal $projected.data.id $grant.id
let grants = tg --token $alice.token grant list --resource team --all-columns | from json | each {|item| $item.data }
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [read] } }) "the grant should be listed on the resource"

let grant = tg --token $alice.token grant $bob.user.id write team | from json
assert ($grant.permissions == { kind: group, value: [read write] }) "granting another permission should update the creator's grant"

let grants = tg --token $alice.token grant list --resource team --all-columns | from json | each {|item| $item.data }
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [read write] } }) "the updated grant should be listed as a permission set"
