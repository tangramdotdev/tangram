use ../../util/test.nu *

# A process can be stored without searching for permission on every referenced object.
let searches = {
	ancestor: { max_depth: 0, max_edges: 0, max_nodes: 0 }
	descendant: { max_depth: 0, max_edges: 0, max_nodes: 0 }
	subtree: { max_depth: 0, max_objects: 0, max_processes: 0 }
}
let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	verification: { permissions: { searches: { unnamed: { initial: $searches, final: $searches } } } }
}
let alice = tg login --raw --name alice | from json
let process = "pcs_00081061050r3gg28a1c60t3gf20"
let data = {
	command: "cmd_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0",
	created_at: 0,
	error: "err_010000000000000000000000000000000000000000000000000000",
	exit: 0,
	finished_at: 1,
	host: "x86_64-linux",
	id: $process,
	log: "blb_010000000000000000000000000000000000000000000000000000",
	output: { kind: "object", value: "fil_010000000000000000000000000000000000000000000000000000" },
	status: "finished",
}
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let response = http put --raw --unix-socket $socket --headers { Authorization: $'Bearer ($alice.token)' } --content-type application/json 'http://localhost/processes' { children: [], data: $data } | from json
