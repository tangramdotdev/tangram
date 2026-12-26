use ../../util/test.nu *

# Process put retains only permissions the caller has for the command and output.
def put-process [socket: string, token: string, id: string, command: string, output: string] {
	let data = {
		command: $command,
		created_at: 0,
		exit: 0,
		finished_at: 1,
		host: "x86_64-linux",
		id: $id,
		output: { kind: "object", value: $output },
		status: "finished",
	}
	http put --raw --unix-socket $socket --headers { Authorization: $'Bearer ($token)' } --content-type application/json 'http://localhost/processes' { children: [], data: $data } | ignore
}

let root = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let reader = tg login --raw --name reader | from json
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let command = tg --token $root put 'tg.command({"executable":"/bin/true","host":"x86_64-linux"})' | referent node
let subtree = tg --token $root put 'tg.file("subtree grant")' | referent node
let node = tg --token $root put 'tg.file("node grant")' | referent node
let wrong = tg --token $root put 'tg.file("wrong resource")' | referent node
tg --token $root grant $bob.user.id object_node $node
tg --token $root grant $bob.user.id object_subtree $command
tg --token $root grant $bob.user.id object_subtree $subtree
tg --token $root index --database
let node_child = tg --token $root object children $node | from json | first | referent node

# Disable permission searches for each put.
server stop $local
let config = open $local.config_path
let searches = {
	ancestor: { max_depth: 0, max_edges: 0, max_nodes: 0 }
	descendant: { max_depth: 0, max_edges: 0, max_nodes: 0 }
	subtree: { max_depth: 0, max_objects: 0, max_processes: 0 }
}
$config | upsert verification.permissions { searches: { unnamed: { initial: $searches, final: $searches } } } | to json | save --force $local.config_path
let local = server start $local
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let subtree_process = "pcs_00081061050r3gg28a1c60t3gf20"
let node_process = "pcs_00081061050r3gg28a1c60t3gf40"
let wrong_process = "pcs_00081061050r3gg28a1c60t3gf80"
put-process $socket $bob.token $subtree_process $command $subtree
put-process $socket $bob.token $node_process $command $node
put-process $socket $bob.token $wrong_process $command $wrong

# Read through process field grants after cache expiry.
server stop $local
$config | to json | save --force $local.config_path
let local = server start $local
for process in [$subtree_process $node_process $wrong_process] {
	tg --token $root grant $reader.user.id process_node_command_objects $process | ignore
	tg --token $root grant $reader.user.id process_node_output_objects $process | ignore
}
tg --token $root index --database
success (tg --token $reader.token get --bytes $command | complete) "the permissions authorized by the command grant must be preserved"
assert equal (tg --token $reader.token cat $subtree) "subtree grant" "the permissions authorized by the subtree grant must be preserved"
success (tg --token $reader.token get --bytes $node | complete) "the permissions authorized by the node grant must be preserved"
failure (tg --token $reader.token get --bytes $node_child | complete) "a node grant must not grant access to descendants"
failure (tg --token $reader.token get --bytes $wrong | complete)
