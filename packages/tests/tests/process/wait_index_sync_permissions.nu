use ../../util/test.nu *

# An indexed wait authorizes pending outcome objects for readers of the corresponding field.
let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.token },
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let bob = tg --url $remote.url login --verbose --name bob | from json
let carol = tg --url $remote.url login --verbose --name carol | from json

for field in [output error log] {
	let operation = if $field == log { 'get' } else { 'wait' }
	let push_watch = tg --url $runner.url checkpoint watch runner.process.outcome.sync.started | from json | get watch
	let source = if $field == output {
		'export default () => tg.file("indexed output");'
	} else if $field == error {
		'export default () => { throw new Error("indexed error"); };'
	} else {
		'export default () => { console.log("indexed log"); return tg.file("indexed output"); };'
	}
	let path = artifact { tangram.ts: $source }
	let spawned = tg --url $remote.url --token $root_token build --detach --verbose $path | from json
	let process = $spawned.process | split row '?' | first
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.outcome.sync.started $push_watch | complete) "the outcome sync must be held"
	tg --url $remote.url --token $root_token grant $alice.user.id process_node,process_node_output_objects,process_node_error_objects,process_node_log_objects $process | ignore
	tg --url $remote.url --token $root_token grant $bob.user.id process_node $process | ignore
	tg --url $remote.url --token $root_token index --database

	timeout 30s tg --url $remote.url --token $root_token wait $process | ignore
	tg --url $remote.url --token $root_token index
	# Hold the control response so the index answers.
	let indexed_watch = tg --url $remote.url --token $root_token checkpoint watch process.get.control | from json | get watch
	let output = timeout 30s tg --url $remote.url --token $root_token $operation $process | from json
	tg --url $remote.url --token $root_token checkpoint unwatch process.get.control $indexed_watch
	let object = if $field == output { $output.output.value } else if $field == error { $output.error } else { $output.log }

	if $field != log {
		failure (timeout 10s tg --url $remote.url --token $carol.token get $object | complete)
	}

	# Hold the control response so an automatic wait must return the indexed outcome.
	let control_watch = tg --url $remote.url --token $root_token checkpoint watch process.get.control | from json | get watch
	let automatic = timeout 10s tg --url $remote.url --token $root_token $operation $process | from json
	assert equal $automatic $output
	tg --url $remote.url --token $root_token checkpoint unwatch process.get.control $control_watch

	tg --url $remote.url --token $bob.token index
	let node_output_objects = timeout 10s tg --url $remote.url --token $bob.token $operation $process | from json
	let node_object = if $field == output { $node_output_objects.output.value } else if $field == error { $node_output_objects.error } else { $node_output_objects.log }
	assert equal $node_object $object

	if $field == output {
		tg --url $remote.url --token $root_token grant $bob.user.id process_node_output_objects $process | ignore
		tg --url $remote.url --token $root_token index --database
		tg --url $remote.url --token $bob.token index
		let partial = timeout 10s tg --url $remote.url --token $bob.token $operation $process | from json
		assert equal $partial.output.value $object
	}

	if $field == error {
		tg --url $remote.url --token $root_token grant $bob.user.id process_node_error_objects $process | ignore
		tg --url $remote.url --token $root_token index --database
		tg --url $remote.url --token $bob.token index
		let partial = timeout 10s tg --url $remote.url --token $bob.token $operation $process | from json
		assert ($partial.output? == null) "an error-only outcome must not contain output objects"
		assert equal $partial.error $object
	}

	tg --url $remote.url --token $alice.token index
	let authorized = timeout 10s tg --url $remote.url --token $alice.token $operation $process | from json
	let authorized_object = if $field == output { $authorized.output.value } else if $field == error { $authorized.error } else { $authorized.log }
	assert equal $authorized_object $object
	tg --url $runner.url checkpoint unwatch runner.process.outcome.sync.started $push_watch
	let read = timeout 30s tg --url $remote.url --token $alice.token get $authorized_object | complete
	success $read
	if $field != log {
		failure (tg --url $remote.url --token $carol.token get $object | complete)
	}
}
