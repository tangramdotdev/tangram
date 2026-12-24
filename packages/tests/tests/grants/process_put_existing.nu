use ../../util/test.nu *

# PUT with matching process data and children grants node permission. PUT with a different exit code fails.
let root_token = random chars
let local = server spawn --config { authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let process = "pcs_00081061050r3gg28a1c60t3gf20"
let data = {
	command: "cmd_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0",
	created_at: 0,
	exit: 0,
	finished_at: 1,
	host: "x86_64-linux",
	id: $process,
	status: "finished",
}

# Both commands require the ID in the data.
let missing = $data | reject id | to json
failure (tg --token $alice.token process put $missing | complete)
failure ($missing | tg --token $alice.token put --kind process | complete)

failure (tg --token $alice.token process put --children '{}' ($data | to json) | complete)
let child = { process: { node: "pcs_00041061050r3gg28a1c60t3gf20" } }
failure (tg --token $alice.token process put --children ([$child $child] | to json) ($data | to json) | complete)
assert equal (tg --token $alice.token process put --children '[]' --raw ($data | to json) | from json) {}
assert equal (tg --token $alice.token process get $process | from json | get id) $process
failure (tg --token $bob.token process put --children '[]' ($data | upsert exit 1 | to json) | complete)
failure (tg --token $bob.token process get $process | complete)
tg --token $bob.token process put ($data | to json)
failure (tg --token $bob.token process get $process | complete)
assert equal ($data | to json | tg --token $bob.token put --kind process --children '[]' --raw | from json) {}
success (tg --token $bob.token process get $process | complete)

let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let response = http put --raw --unix-socket $socket --headers { Authorization: $'Bearer ($bob.token)' } --content-type application/json 'http://localhost/processes' { children: [], data: $data } | from json
for token in [$alice.token $bob.token] {
	failure (tg --token $token process put --children '[]' ($data | upsert exit 1 | to json) | complete)
}
let stored = tg --token $alice.token process get $process | from json
assert equal $stored.exit 0

# Root cannot modify a finished process.
failure (tg --token $root_token process put --children '[]' ($data | upsert exit 1 | to json) | complete)
let stored = tg --token $alice.token process get $process | from json
assert equal $stored.exit 0
