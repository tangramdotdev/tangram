use ../../util/test.nu *

# Without anonymous ownership, a public writer can update an existing tag but cannot claim new names or run a new build.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
let target = tg --token $alice.token put --no-tokens 'tg.file("first")' | referent node
tg --token $alice.token tag put shared $target
tg --token $alice.token grant public write shared
tg --token $alice.token index
let config = mktemp
{} | to json | save -f $config
with-env { TANGRAM_CONFIG: $config } {
	let replacement = tg put --no-tokens 'tg.file("second")' | referent node
	tg tag put --force shared $replacement
	assert equal (tg tag get shared | from json | get target.id) $replacement
	failure (tg tag put new $replacement | complete) "anonymous clients cannot claim a new tag by default"
	failure (tg sandbox create --no-network | complete) "anonymous clients cannot own a new sandbox by default"
	let path = artifact { tangram.ts: 'export default function () { return "hello"; }' }
	failure (tg build $path | complete) "anonymous clients cannot own a new build by default"
}
