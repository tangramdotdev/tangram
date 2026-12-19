use ../../util/test.nu *

# Commands return IDs usable by the caller without transferring access.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let path = artifact { hello: (file "private contents") }

let checked_in = tg --token $alice.token checkin $path | str trim
let written = tg --token $alice.token write "private blob" | str trim
let put = tg --token $alice.token put 'tg.file("private file")' | str trim
let raw = tg --token $alice.token get --bytes $put
let put_bytes = $raw | tg --token $alice.token put --bytes --kind fil | str trim
let bundled = tg --token $alice.token bundle $checked_in | str trim

for referent in [$checked_in $written $put $put_bytes $bundled] {
	let id = $referent | referent node
	success (tg --token $alice.token get $referent | complete)
	if not ($id starts-with 'blb_') {
		failure (tg --token $bob.token get $id | complete) $'the bare ID ($id) should not authorize another user'
	}
}

let module = artifact { tangram.ts: 'export default () => "done";' }
for referent in [
	(tg --token $alice.token spawn $module | str trim)
	(tg --token $alice.token build --detach $module | str trim)
	(tg --token $alice.token run --sandbox --detach $module | str trim)
] {
	let id = $referent | referent node
	failure (tg --token $bob.token process get $id | complete)
	success (tg --token $alice.token process get $referent | complete)
	success (tg --token $alice.token wait $referent | complete)
}

# Keep a sandbox's location option.
let sandbox = tg --token $alice.token sandbox create --no-network | str trim
failure (tg --token $bob.token sandbox get ($sandbox | referent node) | complete)
success (tg --token $alice.token sandbox get $sandbox | complete)
assert ($sandbox | str contains 'location=local')
tg --token $alice.token sandbox destroy ($sandbox | referent node)
