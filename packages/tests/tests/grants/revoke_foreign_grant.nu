use ../../util/test.nu *

# An admin cannot revoke a grant another grantor created; revocation only affects the actor's own grant.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let carol = tg login --verbose --name carol | from json

tg --token $alice.token group create team
tg --token $alice.token grant $carol.user.id admin team

# Carol grants Bob write on the team.
tg --token $carol.token grant $bob.user.id write team

# Alice, though also an admin, did not create Carol's grant, so her revoke finds nothing of her own to remove.
let output = tg --token $alice.token revoke $bob.user.id write team | complete
failure $output "an admin should not be able to revoke a grant another grantor created"
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to revoke the grant
	   resource = team
	   subject = usr_0000000000000000000000000000
	-> the request failed
	   status = 404 Not Found
	-> failed to find the grant

'

# Carol's grant survives, so Bob retains the write access she conferred.
let grants = tg --token $alice.token grant list --resource team --all-columns | from json | each {|item| $item.data }
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [write] } }) "Carol's grant should survive Alice's failed revoke"
tg --token $bob.token group create team/bob-sub
