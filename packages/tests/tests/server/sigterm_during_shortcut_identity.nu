use ../../util/test.nu *

# SIGTERM stops a runner promptly even when a shortcut has not completed its sandbox or process control handshake.

for kind in [sandbox process] {
	let root_token = random chars
	let remote = server spawn --name $'remote-($kind)' --config {
		authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
		indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
		roles: [api indexer scheduler],
		scheduler: { durable: true },
	}
	let created = tg --url $remote.url --token $root_token runner create | from json
	let runner = server spawn --name $'runner-($kind)' --config {
		checkpoints: true,
		remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
		roles: [api indexer runner],
		runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, id: $created.data.id, remote: default, sandbox_pool_size: 1, token: $created.token.string },
	}
	let alice = tg --url $remote.url login --raw --name alice | from json
	let local = server spawn --name $'local-($kind)' --config {
		remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
	}
	# A shortcut sandbox's connection is the only one that carries a proof, and a shortcut process connects process control after the parent's connection.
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
			export default () => tg.build(child).sandbox();
			export function child() { return 0; }
		',
	}
	let build = job spawn {
		let id = job id
		tg --url $local.url build --remote $path | complete | job send --tag $id 0
	}

	success (tg --url $runner.url checkpoint wait --timeout 30s runner.sandbox.pool.take $pool_watch | complete)
	tg --url $runner.url checkpoint continue runner.sandbox.pool.take $pool_watch 0
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.process.start $start_watch | complete)
	tg --url $runner.url checkpoint unwatch runner.process.start $start_watch
	if $kind == 'process' {
		success (tg --url $runner.url checkpoint wait --timeout 30s $checkpoint $control_watch | complete)
		tg --url $runner.url checkpoint continue $checkpoint $control_watch 0
	}
	success (tg --url $runner.url checkpoint wait --timeout 30s runner.sandbox.pool.take $pool_watch | complete)
	tg --url $runner.url checkpoint unwatch runner.sandbox.pool.take $pool_watch
	success (tg --url $runner.url checkpoint wait --timeout 30s $checkpoint $control_watch | complete)

	# Leave the handshake blocked and terminate the runner.
	let pid = server_pid $runner.directory
	kill --signal 15 $pid
	wait_for_exit --timeout 20sec $pid "the runner should exit without waiting for the shortcut handshake"
	failure (job recv --tag $build --timeout 30sec) "stopping the runner should cancel the build"
	server stop $local
	server stop $remote
}
