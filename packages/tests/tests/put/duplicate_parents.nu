use ../../util/test.nu *

# Putting duplicate parent references preserves authorization for the stored directory.

let root_token = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	verification: {
		permissions: {
			searches: { unnamed: { final: false } }
		}
	}
}
let alice = tg login --raw --name alice | from json
for reverse in [false true] {
	let file = tg --token $root_token put (['tg.file("duplicate parent ' ($reverse | into string) '")'] | str join) | referent node
	tg --token $root_token grant $alice.user.id object_subtree $file
	tg --token $root_token index --database
	let entry = (['tg.directory({ "file": ' $file ' })'] | str join)
	let directory = tg --token $alice.token put (['tg.directory({ "a": ' $entry ', "b": ' $entry ' })'] | str join) | referent node
	tg --token $alice.token index --database
	assert equal (tg --token $alice.token object children $directory | from json | length) 1
}
