use ../../util/test.nu *

# Revoking a grant immediately removes the principal's access, not just the grant record.

let local = server spawn --now '2026-01-01T00:00:00Z' --config { verification: { permissions: { cache: { ttl: 1, named_ttl: 1 } } }, authentication: { root: { token: (random chars) }, users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

tg --token $alice.token group create resource

# Bob can read the resource while the grant exists.
tg --token $alice.token grant $bob.user.id read resource
tg --token $bob.token group get resource

# After revoking the grant, bob loses access entirely.
tg --token $alice.token revoke $bob.user.id read resource
advance_time $local 2sec
tg index --database
let output = tg --token $bob.token group get resource | complete
failure $output "revoking the grant should remove the principal's access"
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to find the group

'
