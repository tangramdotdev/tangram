use ../../util/test.nu *

# A rejected sandbox or process shortcut handshake fails the child, and the runner keeps capacity for a later build.

for kind in [sandbox process] {
	let root_token = random chars
	let remote = server spawn --name $'remote-($kind)' --config {
		authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
		indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
		roles: [api indexer scheduler],
		scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 }, durable: true },
	}
	let created = tg --url $remote.url --token $root_token runner create | from json
	let runner = server spawn --name $'runner-($kind)' --config {
		checkpoints: true,
		remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
		roles: [api indexer runner],
		scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
		runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, id: $created.data.id, remote: default, sandbox_pool_size: 1, token: $created.token.string },
	}
	let alice = tg --url $remote.url login --raw --name alice | from json
	let local = server spawn --name $'local-($kind)' --config {
		remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
	}

	# A shortcut sandbox's connection is the only one that carries a proof, and a process connection names its process, so the child's process connection follows the parent's.
	let checkpoint = $'runner.($kind).control.connect'
	let control_watch = if $kind == 'sandbox' {
		let params = { shortcut: 'true' } | to json --raw
		tg --url $runner.url checkpoint watch $checkpoint --params $params | from json | get watch
	} else {
		tg --url $runner.url checkpoint watch $checkpoint | from json | get watch
	}
	let pool_watch = tg --url $runner.url checkpoint watch runner.sandbox.pool.take | from json | get watch
	let start_watch = tg --url $runner.url checkpoint watch runner.process.start | from json | get watch
	let path = artifact {
		tangram.ts: '
			export default async function () {
				try {
					return await tg.build(child);
				} catch {
					return 42;
				}
			}
			export async function child() {
				// Keep the child running until the rejected connection cancels it.
				while (true) {
					await tg.sleep(60);
				}
			}
		',
	}
	let build = job spawn {
		let job_id = job id
		let output = tg --url $local.url build --remote $path | complete
		$output | job send --tag $job_id 0
	}

	# Let the parent start, then hold the child's sandbox before activation.
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.sandbox.pool.take $pool_watch | complete)
	tg --url $runner.url checkpoint continue runner.sandbox.pool.take $pool_watch 0
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $start_watch | complete)
	tg --url $runner.url checkpoint continue runner.process.start $start_watch 0
	if $kind == 'process' {
		success (tg --url $runner.url checkpoint wait --timeout 30s $checkpoint $control_watch | complete)
		tg --url $runner.url checkpoint continue $checkpoint $control_watch 0
	}
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.sandbox.pool.take $pool_watch | complete)
	tg --url $runner.url checkpoint unwatch runner.sandbox.pool.take $pool_watch
	success (tg --url $runner.url checkpoint wait --timeout 30s $checkpoint $control_watch | complete)
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $start_watch | complete) "the child should start before its handshake"
	tg --url $runner.url checkpoint continue runner.process.start $start_watch 1

	# Reject only new runner-authenticated connections; the parent's assigned control streams remain valid.
	tg --url $remote.url --token $root_token token delete $created.token.data.id
	tg --url $runner.url checkpoint unwatch $checkpoint $control_watch
	let output = job recv --tag $build --timeout 30sec
	success $output "the parent should catch the rejected shortcut handshake"
	assert equal $output.stdout "42\n"
	tg --url $runner.url checkpoint unwatch runner.process.start $start_watch

	# A scheduled build requires the sole CPU allocation, proving that the failed child released its borrow.
	let followup = artifact { tangram.ts: 'export default () => 43' }
	let output = timeout 30s tg --url $local.url build --remote $followup | complete
	success $output "the runner should have capacity for a subsequent scheduled build"
	assert equal $output.stdout "43\n"
	server stop $local
	server stop $runner
	server stop $remote
}
