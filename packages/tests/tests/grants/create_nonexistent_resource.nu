use ../../util/test.nu *

# Granting on a resource that does not exist fails.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

let output = tg --token $alice.token grant $bob.user.id read ghostgroup | complete
failure $output "granting on a nonexistent resource should fail"
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to create the grant
	   resource = ghostgroup
	   subject = usr_0000000000000000000000000000
	-> the request failed
	   status = 500 Internal Server Error
	-> failed to find the resource, or to prove permission to it

'
