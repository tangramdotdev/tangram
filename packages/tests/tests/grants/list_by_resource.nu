use ../../util/test.nu *

# Listing a resource's grants returns every grant on it, including the creator's admin grant.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json

tg --token $alice.token group create team
tg --token $alice.token grant $bob.user.id read team

let grants = tg --token $alice.token grant list --resource team --all-columns | from json | each {|item| $item.data }
assert ($grants | any {|g| $g.subject == $alice.user.id and $g.permissions == { kind: group, value: [admin] } }) "the creator's admin grant should be listed"
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [read] } }) "bob's read grant should be listed"
