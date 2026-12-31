use ../../util/test.nu *

# Direct spawn returns before the command sync completes for command IDs and inline command objects.
for location in [remote 'local(east)'] {
	for inline in [false true] {
		let root_token = random chars
		let instance = instance --cloud=($location != 'remote') --primary-region east --regions [{ name: east } { name: west }] --config {
			cache: { kind: lmdb, map_size: 10_485_760 },
			checkout: { enabled: true },
			index: { kind: lmdb, map_size: 10_485_760 },
			multi_server: false,
			roles: [api indexer scheduler runner],
		}

		# Spawn a scheduler with checkpoints enabled and no local runner.
		let store = { object_max_batch: 1 }
		let remote = server spawn --instance $instance --region east --url (instance region url $instance east) --name remote --config {
			checkpoints: true,
			authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
			indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
			roles: [api indexer scheduler],
			scheduler: { durable: true },
			sync: { get: { store: { lmdb: $store, memory: $store, scylla: $store } } },
		}
		let created = tg --url $remote.url --token $root_token runner create | from json

		# Spawn a separate runner with checkpoints enabled.
		let runner = server spawn --name runner --config {
			checkpoints: true,
			remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
			roles: [api indexer runner],
			runner: { id: $created.data.id, remote: 'default', token: $created.token.string },

		}

		# Create a user and a local server that routes runs through the scheduler.
		let alice = tg --url $remote.url login --raw --name alice | from json
		let config = {
			checkpoints: true,
			authentication: { root: { token: $root_token } },
			remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
		}
		let local = if $location == 'remote' {
			server spawn --name local --config $config
		} else {
			server spawn --instance $instance --region west --name local --config $config
		}

		# Store an executable command only on the local server.
		let architecture = (^uname -m | str replace arm64 aarch64)
		let operating_system = if $nu.os-info.name == 'macos' { 'darwin' } else { $nu.os-info.name }
		let host = $"($architecture)-($operating_system)"
		let contents = "#!/bin/sh\necho hello\n"
		let blob_value = ['tg.blob(' ($contents | to json) ')'] | str join
		let blob = tg --url $local.url put $blob_value | referent node
		let file_value = ['tg.file({"contents":' $blob ',"executable":true})'] | str join
		let file = tg --url $local.url put $file_value | referent node
		let value = (
			['tg.command({"executable":{"artifact":' $file '},"host":' ($host | to json) '})']
			| str join
		)
		let command = (
			tg --url $local.url put $value | referent node
		)

		# Hold the executable blob so the scheduler receives the command before its full graph.
		let store_watch = (
			tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $blob } | to json --raw)
			| from json
			| get watch
		)
		let state_watch = (
			tg --url $runner.url checkpoint watch runner.process.state.inserted
			| from json
			| get watch
		)

		# Hold execution to isolate spawn ordering from concurrent artifact checkout.
		let run_watch = tg --url $runner.url checkpoint watch runner.process.run | from json | get watch
		let push_watch = tg --url $local.url --token $root_token checkpoint watch process.spawn.command.push.finished | from json | get watch
		let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
		let command = if $inline {
			{ executable: { artifact: $file }, host: $host }
		} else {
			$command
		}
		let arg = {
			cached: false,
			command: $command,
			location: $location,
			sandbox: {},
			stderr: 'null',
			stdin: 'null',
			stdout: 'null',
		} | to json --raw
		let spawn = job spawn {
			let job_id = job id
			let output = http post --raw --max-time 30sec --unix-socket $socket --headers { Accept: 'text/event-stream', 'Content-Type': 'application/json', Authorization: $'Bearer ($root_token)' } 'http://localhost/processes/spawn' $arg
			$output | job send --tag $job_id 0
		}
		success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.get.store.object $store_watch | complete) "the push should reach the held command object"
		success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.state.inserted $state_watch | complete) "the process should be scheduled"
		tg --url $runner.url checkpoint unwatch runner.process.state.inserted $state_watch
		let events = job recv --tag $spawn --timeout 30sec
		assert (not ($events | str contains 'event: error')) "the direct spawn request should succeed"
		let output = $events | lines | where { $in starts-with 'data: ' } | last | str substring 6.. | from json
		# The direct spawn client has exited while the command graph is still in flight.
		tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $store_watch
		success (tg --url $local.url --token $root_token checkpoint wait --timeout 30s process.spawn.command.push.finished $push_watch | complete) "the command push should complete after the spawn response"
		tg --url $local.url --token $root_token checkpoint unwatch process.spawn.command.push.finished $push_watch
		success (tg --url $remote.url --token $root_token get $blob | complete) "the remote should store the command blob once the push finishes"
		tg --url $runner.url checkpoint unwatch runner.process.run $run_watch
		let result = tg --url $remote.url --token $root_token process wait $output.process | from json
		assert equal $result.exit 0 ($result | to json --raw)
	}
}
