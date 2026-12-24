use ../../util/test.nu *

# Commands return IDs usable by the caller without transferring access.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let path = artifact { hello: (file "private contents") }

let checked_in = tg --token $alice.token checkin $path
let written = tg --token $alice.token write "private blob"
let put = tg --token $alice.token put 'tg.file("private file")'
let raw = tg --token $alice.token get --bytes $put
let put_bytes = $raw | tg --token $alice.token put --bytes --kind fil
let bundled = tg --token $alice.token bundle $checked_in

for referent in [$checked_in $written $put $put_bytes $bundled] {
	let id = $referent | referent node
	success (tg --token $alice.token get $referent | complete)
	if not ($id starts-with 'blb_') {
		failure (tg --token $bob.token get $id | complete) $'the bare ID ($id) should not authorize another user'
	}
}

let module = artifact { tangram.ts: 'export default () => "done";' }
for referent in [
	(tg --token $alice.token spawn $module)
	(tg --token $alice.token build --detach $module)
	(tg --token $alice.token run --sandbox --detach $module)
] {
	let id = $referent | referent node
	failure (tg --token $bob.token process get $id | complete)
	success (tg --token $alice.token process get $referent | complete)
	success (tg --token $alice.token wait $referent | complete)
}

# Pass the sandbox ID and location independently.
let sandbox = tg --token $alice.token sandbox create --no-network
failure (tg --token $bob.token sandbox get $sandbox | complete)
success (tg --token $alice.token sandbox get --location local $sandbox | complete)
assert equal $sandbox ($sandbox | referent node)
tg --token $alice.token sandbox destroy $sandbox
