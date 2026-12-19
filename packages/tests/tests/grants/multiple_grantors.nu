use ../../util/test.nu *

# Separate grantors can grant overlapping permissions to the same subject on the same resource.

let local = server spawn --now '2026-01-01T00:00:00Z' --config { authorization: { cache: { ttl: 1, named_ttl: 1 } }, authentication: { root: { token: (random chars) }, users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let carol = tg login --verbose --name carol | from json

tg --token $alice.token group create team
tg --token $alice.token grant $carol.user.id admin team

tg --token $alice.token grant $bob.user.id read team
tg --token $carol.token grant $bob.user.id write team

let grants = tg --token $alice.token grant list --resource team --all-columns | from json | each {|item| $item.data }
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [read] } }) "Alice's grant should be listed"
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [write] } }) "Carol's grant should be listed"

tg --token $bob.token group get team
tg --token $alice.token revoke $bob.user.id read team
advance_time $local 2sec
tg --token $bob.token group get team

tg --token $carol.token revoke $bob.user.id write team
advance_time $local 2sec
tg index --database
let output = tg --token $bob.token group get team | complete
failure $output "Bob should lose access after both grantors revoke their grants"
