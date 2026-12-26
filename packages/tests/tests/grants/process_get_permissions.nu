use ../../util/test.nu *

# Process reads authorize the corresponding descendants without permission searches.
def get-process [socket: string, user_token: string, process: string, metadata: bool = false, availability: bool = false] {
	let query = { metadata: $metadata, availability: $availability, source: index }
	let query = $query | url build-query
	http get --unix-socket $socket --headers { Authorization: $'Bearer ($user_token)' } $'http://localhost/processes/($process)?($query)'
}
def put-process [socket: string, root: string, process: string, data: record, children: list = []] {
	http put --raw --unix-socket $socket --headers { Authorization: $'Bearer ($root)' } --content-type application/json 'http://localhost/processes' { children: $children, data: ($data | insert id $process) } | ignore
}
let root = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	object: { permission_ttl: 60 }
	process: { permission_ttl: 60 }
}
let owner = tg login --raw --name owner | from json
let reader = tg login --raw --name reader | from json
let stranger = tg login --raw --name stranger | from json
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let command = tg --token $root put 'tg.command({"executable":"/bin/true","host":"x86_64-linux"})' | referent node
let output = tg --token $root put 'tg.directory({"child":tg.file("output")})' | referent node
let log = tg --token $root put 'tg.blob("log")' | referent node
let error = 'err_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0'
let child = 'pcs_00081061050r3gg28a1c60t3gf20'
let parent = 'pcs_00081061050r3gg28a1c60t3gf40'
let data = { command: $command, error: $error, created_at: 0, exit: 0, finished_at: 1, host: 'x86_64-linux', log: $log, output: { kind: object, value: $output }, status: finished }
put-process $socket $root $child $data
put-process $socket $root $parent $data [{ cached: false, process: { node: $child } }]
for permission in [process_node process_node_command_objects process_node_output_objects] {
	tg --token $root grant $reader.user.id $permission $parent | ignore
}
tg --token $root grant $owner.user.id process_parent $parent | ignore
tg --token $root index --database

let inline = 'pcs_00081061050r3gg28a1c60t3gf60'
let inline_command = {
	args: [{ kind: value, value: { kind: object, value: $output } }],
	env: { INPUT: { kind: value, value: { kind: object, value: $output } } },
	executable: { path: '/bin/true' },
	host: 'x86_64-linux',
	stdin: $log,
}
put-process $socket $root $inline ($data | upsert command $inline_command)
tg --token $root grant $owner.user.id process_parent $inline | ignore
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
for flags in [[false false] [true false] [false true] [true true]] {
	let result = get-process $socket $reader.token $parent $flags.0 $flags.1
	success (tg --token $reader.token get --bytes $result.data.command | complete) 'node command permissions must authorize the command object'
	success (tg --token $reader.token get --depth inf $result.data.output.value | complete) 'node output permissions must authorize the output object subtree'
	failure (tg --token $reader.token process get $child | complete)
	failure (tg --token $reader.token cat $result.data.log | complete)
	if $flags.0 {
		assert not ('command_objects' in ($result.metadata.subtree? | default {} | columns))
		assert not ('log_objects' in ($result.metadata.node? | default {} | columns))
	}
	if $flags.1 {
		assert not ('subtree_log_objects' in ($result.availability | columns))
	}
}
let result = get-process $socket $owner.token $parent
success (tg --token $owner.token cat $result.data.log | complete) 'the derived log permission must authorize the log'
assert equal (tg --token $owner.token process children $parent | from json | get 0.id) $child
let child_result = get-process $socket $owner.token $child
success (tg --token $owner.token get --bytes $child_result.data.command | complete) 'the derived child permission must authorize the child command'
success (tg --token $owner.token get --depth inf $child_result.data.output.value | complete) 'the derived child permission must authorize the child output subtree'
success (tg --token $owner.token get --bytes $result.data.command | complete) 'the derived command permission must work without a permission search'
success (tg --token $owner.token get --bytes $result.data.output.value | complete) 'the derived output permission must work without a permission search'

let result = get-process $socket $owner.token $inline
for referent in [$result.data.command.args.0.value.value $result.data.command.env.INPUT.value.value] {
	success (tg --token $owner.token get --depth inf $referent | complete) 'inline command object references must authorize their subtrees'
}
let stdin = $result.data.command.stdin
success (tg --token $owner.token cat $stdin | complete) 'the inline command stdin must authorize its blob'
