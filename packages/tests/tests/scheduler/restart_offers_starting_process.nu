use ../../util/test.nu *
use ../../util/nats.nu *

# A process that a runner is starting runs once, and is not failed, when its scheduler restarts and offers it again with another request ID.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let nats = spawn_nats
let root = random chars
let common = {
	authentication: { root: { token: $root } },
	checkpoints: true,
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	messenger: { kind: nats, url: $nats.url },
	multi_server: true,
	scheduler: { durable: true, runner_ttl: 300 },
}
let instance = instance --cloud --config $common
let gateway = server spawn --instance $instance --name gateway --config { roles: [api] }
let scheduler = server spawn --instance $instance --name scheduler --config { roles: [api indexer scheduler] }
let created = tg --url $gateway.url --token $root runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $gateway.url } } },
	runner: { id: $created.data.id, remote: "default", scheduler_ttl: 300, token: $created.token.string },
}
let path = artifact {
	tangram.ts: '
		export function spin() {
			return tg.command({
				args: ["-ec", "while :; do :; done"],
				executable: "/bin/sh",
				host: tg.host.current,
			});
		}
	',
}
let id = checkin push $gateway $path --token $root
let command = tg --url $gateway.url --token $root build $'($id)#spin'
let sandbox = tg --url $gateway.url --token $root sandbox create --wait --no-ttl | referent node
let not_ready = { kind: not_ready, sandbox: $sandbox }

# Hold a process that is starting, so that the runner keeps the sandbox when it restarts in place.
let signal = checkpoint watch runner.process.index.signal --url $runner.url
timeout 30s tg --url $gateway.url --token $root spawn $'--sandbox=($sandbox)' $command | ignore
checkpoint wait $signal | ignore

# Spawn while the runner is restarting. It responds that it is not ready, after which the scheduler offers the process with another request ID. The second response shows that the scheduler received the first.
let shutdown = checkpoint watch server.shutdown --url $runner.url
^kill -USR1 $runner.pid
checkpoint wait $shutdown | ignore
let response = checkpoint watch sandbox.control.response.publish --params $not_ready --token $root --url $gateway.url
let process = timeout 30s tg --url $gateway.url --token $root spawn --raw $'--sandbox=($sandbox)' $command | from json | get process
let first = checkpoint pass $response
checkpoint wait $response --after $first.hit | ignore
let pid = server_pid $gateway.directory
kill --signal 9 $pid
wait_for_exit $pid
checkpoint unwatch $shutdown
checkpoint unwatch $signal
wait_for_exit --timeout 40sec $runner.pid
let runner = server start $runner

# Hold the replacement once it accepts the process and before the process starts.
let insert = checkpoint watch runner.process.state.insert --params { process: $process } --url $runner.url
let gateway = server start $gateway
checkpoint wait $insert | ignore

# Restart the scheduler, which offers the process again with its original request ID, and hold the process until the runner responds to the offer.
for server in [$gateway $scheduler] {
	let pid = server_pid $server.directory
	kill --signal 9 $pid
	wait_for_exit $pid
}
let gateway = server start $gateway
let response = checkpoint watch sandbox.control.response.publish --params $not_ready --token $root --url $gateway.url
let scheduler = server start $scheduler
checkpoint pass $response | ignore
checkpoint unwatch $response
checkpoint unwatch $insert

# The process runs, so that the signal is what ends it.
success (timeout 30s tg --url $gateway.url --token $root signal --signal KILL $process | complete) 'the process should receive the signal'
let outcome = timeout 30s tg --url $gateway.url --token $root wait $process | from json
assert equal $outcome.error? null 'the process should not fail'
assert equal $outcome.exit 137 'the signal should end the process'
tg --url $gateway.url --token $root sandbox destroy $sandbox
