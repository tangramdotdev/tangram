use ../../util/test.nu *

# A runner read warms permissions for command, output, and child objects.
def get-process [socket: string, bearer: string, process: string, metadata: bool = false, availability: bool = false] {
	let query = { metadata: $metadata, availability: $availability, source: runner }
	let query = $query | url build-query
	http get --max-time 10sec --unix-socket $socket --headers { Authorization: $'Bearer ($bearer)' } $'http://localhost/processes/($process)?($query)'
}
def module-referent [command: record] {
	let referent = $command.node.args
		| where {|arg| $arg.kind == 'value' and $arg.value.kind == 'module' }
		| first
		| get value.value.referent
	$referent.node
}
let root = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	advanced: { checkpoints: true }
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	object: { permission_ttl: 60 }
	process: { permission_ttl: 60 }
	runner: { process_state_ttl: 60, sandbox_state_ttl: 60 }
}
let reader = tg login --verbose --name reader | from json
let stranger = tg login --verbose --name stranger | from json
let path = artifact {
	tangram.ts: 'export default async () => await tg.build(child); export function child() { return tg.file("runner-output"); }'
}
let retention = tg --token $root checkpoint watch runner.process.control.linger.finished | from json | get watch
let spawned = tg --token $root build --detach --verbose $path | from json
let process = $spawned.process | referent node
tg --token $root wait $process | ignore
tg --token $root index
tg --token $root index
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
for permission in [process_node process_node_command_objects process_node_output_objects] {
	tg --token $root grant $reader.user.id $permission $process | ignore
}
tg --token $root index --database
let baseline = get-process $socket $reader.token $process true true
failure (tg --token $stranger.token process get $process | complete)
tg --token $root grant $stranger.user.id process_parent $process
tg --token $root index --database
for flags in [[false false] [true false] [false true] [true true]] {
	let result = get-process $socket $stranger.token $process $flags.0 $flags.1
	let child = get-process $socket $stranger.token ($result.data.children.0.process | referent node)
	success (tg --token $stranger.token get --bytes $child.data.output.node.value | complete) 'child access must authorize the child output'
	success (tg --token $stranger.token get --bytes (module-referent $result.data.command) | complete) 'command access must authorize the command objects'
	success (tg --token $stranger.token get --bytes $result.data.output.node.value | complete) 'output access must authorize the output'
	if $flags.0 { assert ('output_objects' in ($result.metadata.node? | default {} | columns)) }
	if $flags.1 { assert ('node_output_objects' in ($result.availability | columns)) }
}

for flags in [[false false] [true false] [false true] [true true]] {
	let result = get-process $socket $reader.token $process $flags.0 $flags.1
	success (tg --token $reader.token get --bytes (module-referent $result.data.command) | complete) 'process access must authorize the command objects'
	success (tg --token $reader.token get --bytes $result.data.output.node.value | complete) 'process access must authorize the output'
	assert equal $result.data.children.0.process $baseline.data.children.0.process
	assert equal $result.data.log? $baseline.data.log?
	if $flags.0 {
		assert not ('output_objects' in ($result.metadata.subtree? | default {} | columns))
		assert not ('log_objects' in ($result.metadata.node? | default {} | columns))
	}
	if $flags.1 { assert not ('node_log_objects' in ($result.availability | columns)) }
}
tg --token $root checkpoint unwatch runner.process.control.linger.finished $retention
