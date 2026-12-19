use ../../util/test.nu *

# Revoking one permission from a grant leaves the remaining permissions and their access intact.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json

tg --token $alice.token group create team
tg --token $alice.token grant $bob.user.id read,write team

# Revoking only write leaves read on the grant record.
tg --token $alice.token revoke $bob.user.id write team
tg index --database
let grants = tg --token $alice.token grant list --resource team --all-columns | from json | each {|item| $item.data }
assert ($grants | any {|g| $g.subject == $bob.user.id and $g.permissions == { kind: group, value: [read] } }) "the grant should retain read after revoking write"

# Bob keeps read access but loses the write operation of creating a subgroup.
tg --token $bob.token group get team
let output = tg --token $bob.token group create team/bob-sub | complete
failure $output "revoking write should remove the ability to create a subgroup"
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to create the group
	   specifier = team/bob-sub
	-> the request failed
	   status = 500 Internal Server Error
	-> unauthorized

'
