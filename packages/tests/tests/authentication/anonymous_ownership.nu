use ../../util/test.nu *

# Anonymous ownership allows public administration of new names and preserves other users' permissions.

let local = server spawn --config { authentication: { anonymous_ownership: true, users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
tg --token $alice.token group create private
tg --token $alice.token index
let config = mktemp
{} | to json | save -f $config
with-env { TANGRAM_CONFIG: $config } {
	assert equal (tg whoami) anonymous
	failure (tg group create private/child | complete) "Alice's group should remain private"
	tg group create team
	tg organization create example
	tg organization members add example $alice.user.id
	assert ($alice.user.id in (tg organization members list example | from json))
	tg organization members remove example $alice.user.id
	assert ($alice.user.id not-in (tg organization members list example | from json))
	tg grant $alice.user.id read team
	tg revoke $alice.user.id read team
	tg --token $alice.token group create team/child
	tg group delete team/child
	tg group delete team
	tg organization delete example
}
