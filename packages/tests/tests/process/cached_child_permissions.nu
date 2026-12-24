use ../../util/test.nu *

# Reading a cached child's output requires permission on the remote that holds it.

let remote_root = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $remote_root }, users: { providers: { insecure: true } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let remote_bob = tg --url $remote.url login --raw --name bob | from json
let path = artifact {
	tangram.ts: '
		export function child() { return tg.file("private cached output"); }
		export default async function () {
			await tg.build(child).cached(true);
			return "done";
		}
	',
}
let child = tg --url $remote.url --token $alice.token build --detach $'($path)#child' | referent node
tg --url $remote.url --token $alice.token wait $child | ignore
tg --url $remote.url --token $alice.token index
tg --url $remote.url --token $remote_root index
tg --url $remote.url --token $alice.token index
let child_data = tg --url $remote.url --token $alice.token process get --local $child | from json
let file = $child_data.output.value | referent node
failure (tg --url $remote.url --token $remote_bob.token wait $child | complete) "an unrelated user must not read the cached process"

let local_root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $local_root }, users: { providers: { insecure: true } } },
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let bob = tg --url $local.url login --raw --name bob | from json
let carol = tg --url $local.url login --raw --name carol | from json
tg --url $local.url --token $bob.token remote put default $remote.url
let parent = tg --url $local.url --token $local_root build --detach $path | referent node
tg --url $local.url --token $local_root wait $parent | ignore
tg --url $local.url --token $local_root index
tg --url $local.url --token $local_root index
tg --url $local.url --token $local_root grant $bob.user.id process_parent $parent | ignore
tg --url $local.url --token $local_root grant $carol.user.id process_node $parent | ignore
failure (tg --url $local.url --token $local_root object get --bytes --local $file | complete) "the cached output should remain on the remote"
failure (tg --url $local.url --token $bob.token wait --remote $child | complete) "the local parent relationship alone must not authorize access on the remote"

# Both readers can discover the child by ID.
for reader in [$carol $bob] {
	let children = tg --url $local.url --token $reader.token process children --all-columns --local $parent | from json
	assert equal ($children | length) 1
	assert equal ($children.0.id) $child
	assert equal $children.0.cached true
	if $children.0.location? != null { assert equal $children.0.location remote }
	let data = tg --url $local.url --token $reader.token process get --local $parent | from json
	assert equal ($data.children | length) 1
	assert equal $data.children.0.process.node $children.0.id
	assert equal $data.children.0.process.name? $children.0.name?
	assert equal $data.children.0.cached $children.0.cached
	failure (tg --url $local.url --token $reader.token wait $children.0.id | complete) "listing children must not give the reader remote access"
}

# Alice grants Bob access on the remote.
let children = tg --url $local.url --token $bob.token process children --all-columns --local $parent | from json
tg --url $local.url --token $bob.token login --remote=default --name bob | ignore
failure (tg --url $local.url --token $bob.token wait $children.0.id | complete) "Bob needs permission on the remote"
tg --url $remote.url --token $alice.token grant $remote_bob.user.id process_parent $child | ignore
tg --url $remote.url --token $remote_root index
let outcome = tg --url $local.url --token $bob.token wait $children.0.id | from json
let output = tg --url $local.url --token $bob.token cat $outcome.output.value | complete
success $output "the remote grant should let Bob read the output"
assert equal $output.stdout 'private cached output'
