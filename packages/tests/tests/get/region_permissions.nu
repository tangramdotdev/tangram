use ../../util/test.nu *

# Reading a directory from a peer region lets the caller reuse its children locally.
let regions = [{ name: a }, { name: b }]
let config = { authentication: { users: { providers: { insecure: true } } } }
let instance = instance --cloud --primary-region a --regions $regions --config $config
let a = server spawn --name a --instance $instance --region a --url (instance region url $instance a)
let b = server spawn --name b --instance $instance --region b --url (instance region url $instance b)
let alice = tg --url $a.url login --raw --name alice | from json
let bob = tg --url $a.url login --raw --name bob | from json
let eve = tg --url $a.url login --raw --name eve | from json

# Alice and Bob store identical bytes in different regions.
let value = 'tg.directory({ "file": tg.file("contents") })'
let directory = tg --url $a.url --token $alice.token put $value | referent node
let file = tg --url $a.url --token $alice.token object children $directory | from json | get 0 | referent node
tg --url $b.url --token $bob.token put $value | ignore
tg --url $a.url --token $alice.token index
tg --url $b.url --token $bob.token index
failure (tg --url $b.url --token $alice.token object get --bytes --location='local(b)' $file | complete)

# Use bare IDs so no permission travels with the request.
tg --url $b.url --token $alice.token object get --bytes --location='local(a)' $directory | ignore
for id in [$directory $file] {
	success (tg --url $b.url --token $alice.token object get --bytes --location='local(b)' $id | complete)
	failure (tg --url $b.url --token $eve.token object get --bytes --location='local(b)' $id | complete)
}

# Read the parent in A and use its permissions to list the children in B for Alice alone.
let child = "pcs_00081061050r3gg28a1c60t3gf20"
let parent = "pcs_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0"
let data = {
	command: "cmd_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0",
	created_at: 0,
	finished_at: 0,
	host: "test",
	sandbox: "sbx_00041061050r3gg28a1c60t3gf20",
	status: "finished",
}
for entry in [{ url: $a.url, token: $alice.token }, { url: $b.url, token: $bob.token }] {
	tg --url $entry.url --token $entry.token process put --children '[]' ($data | insert id $child | to json)
	let children = [{ cached: false, process: { node: $child } }]
	tg --url $entry.url --token $entry.token process put --children ($children | to json) ($data | insert id $parent | to json)
	tg --url $entry.url --token $entry.token index
}
failure (tg --url $b.url --token $alice.token process get --location='local(b)' $child | complete)
tg --url $b.url --token $alice.token process get --location='local(a)' $parent | ignore
assert equal (tg --url $b.url --token $alice.token process children --location='local(b)' $parent | from json | get 0.id) $child
for id in [$parent $child] {
	success (tg --url $b.url --token $alice.token process get --location='local(b)' $id | complete)
	failure (tg --url $b.url --token $eve.token process get --location='local(b)' $id | complete)
}
