use ../../util/test.nu *

# Remote children load with the configured account on trusted and untrusted remotes.

let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let directory = tg --url $remote.url --token $alice.token put 'tg.directory({ "file": tg.file("hello") })' | referent node
tg --url $remote.url --token $alice.token index
let child = tg --url $remote.url --token $alice.token object children $directory | from json | first | referent node

for trusted in [false true] {
	let local = server spawn --name $'local-($trusted)' --config {
		remotes: { entries: { default: { token: $alice.token, trusted: $trusted, url: $remote.url } } }
	}
	let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
	let query = 'location=remote'
	let output = http get --max-time 10sec --headers { Accept: 'application/json' } --unix-socket $socket $'http://localhost/objects/($directory)?($query)'
	assert equal $output.data.kind directory
	let output = http get --max-time 10sec --headers { Accept: 'application/json' } --unix-socket $socket $'http://localhost/objects/($child)?($query)'
	assert equal $output.data.kind file

	let reference = $'($directory)?location=remote'
	let output = tg --url $local.url get --depth inf $reference | complete
	success $output
	assert equal ($output.stdout | str trim) 'tg.directory({"file":blb_01t10ptmtyxpb108ztd4np15vt0jm9qnfkfny07vr8yp7tebj04dgg})'
}
