use ../../util/test.nu *

# A user can list their own grants but not another user's grants.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --verbose --name alice | from json
let eve = tg login --verbose --name eve | from json

# Eve can list her own grants through inherent self-admin.
let own = tg --token $eve.token grant list --subject $eve.user.id --all-columns | from json | each {|item| $item.data }
assert (($own | length) == 0) "a user should be able to list their own grants"

# Eve cannot list Alice's grants without admin on Alice.
let output = tg --token $eve.token grant list --subject $alice.user.id | complete
failure $output "a user should not be able to list another user's grants"
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to find the subject

'
