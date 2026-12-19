use ../../util/test.nu *

# Process access includes each inline command argument.

let root = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}
let alice = tg login --verbose --name alice | from json
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand

# Put two distinct objects and a process with an inline command referencing both.
let first = tg --token $root put 'tg.directory({"a": tg.file("first")})' | referent node
let second = tg --token $root put 'tg.directory({"b": tg.file("second")})' | referent node
tg --token $root index
let process = 'pcs_00081061050r3gg28a1c60t3gf80'
let data = {
	children: []
	command: {
		node: {
			args: [
				{ kind: value, value: { kind: object, value: $first } }
				{ kind: value, value: { kind: object, value: $second } }
			]
			executable: { node: { path: '/bin/true' } }
			host: 'x86_64-linux'
		}
	}
	created_at: 0
	exit: 0
	finished_at: 1
	host: 'x86_64-linux'
	status: finished
}
http put --raw --unix-socket $socket --headers { Authorization: $'Bearer ($root)' } --content-type application/json $'http://localhost/processes/($process)' { data: $data } | ignore
tg --token $root grant $alice.user.id process_parent $process | ignore
tg --token $root index

let result = http get --unix-socket $socket --headers { Authorization: $'Bearer ($alice.token)' } $'http://localhost/processes/($process)?metadata=true'
for id in [$first $second] {
 success (tg --token $alice.token get --bytes $id | complete)
}
let graph = tg --token $root put 'tg.graph({ "nodes": [{ "kind": "file", "contents": tg.blob("export default () => 1;") }] })' | referent node
tg --token $root grant $alice.user.id object_subtree $graph | ignore
tg --token $root index
let module = { kind: typescript, referent: { node: $'graph=($graph)&index=0&kind=file', options: {} } }
let loaded = http post --max-time 10sec --content-type application/json --headers { Authorization: $'Bearer ($alice.token)' } --unix-socket $socket http://localhost/modules/load ({ module: $module } | to json --raw)
assert equal $loaded.text 'export default () => 1;'
