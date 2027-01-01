use ../../util/test.nu *
use ../../util/nats.nu *

# A runner that restarts in place before its response to a spawn is delivered keeps the process when the scheduler offers it again.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let nats = spawn_nats
let root = random chars
let common = {
	authentication: { root: { token: $root } },
	checkpoints: true,
	messenger: { kind: nats, url: $nats.url },
	multi_server: true,
	scheduler: { runner_ttl: 300 },
}
let instance = instance --cloud --config $common
let gateway = server spawn --instance $instance --name gateway --config { roles: [api] }
server spawn --instance $instance --name scheduler --config { roles: [api indexer scheduler] } | ignore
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
let sandbox = tg --url $gateway.url --token $root sandbox create --wait | referent node

# Hold the runner just before it answers the spawn, and kill the gateway, so that the response is not delivered.
let signal = checkpoint watch runner.process.index.signal --url $runner.url
let process = timeout 30s tg --url $gateway.url --token $root spawn --raw $'--sandbox=($sandbox)' $command | from json | get process
checkpoint wait $signal | ignore
let pid = server_pid $gateway.directory
kill --signal 9 $pid
wait_for_exit $pid
checkpoint unwatch $signal

# Restart the runner in place, which hands the process to its replacement once the process has started.
^kill -USR1 $runner.pid
wait_for_exit --timeout 40sec $runner.pid
let runner = server start $runner

# Start the gateway, and wait for the replacement to answer the spawn that the scheduler offers again.
let answered = checkpoint watch runner.process.answered --url $runner.url --params { sandbox: $sandbox }
let gateway = server start $gateway
checkpoint wait $answered | ignore
checkpoint unwatch $answered

# The process still runs, so that the signal is what ends it.
success (timeout 30s tg --url $gateway.url --token $root signal --signal KILL $process | complete) 'the process should receive the signal'
let outcome = timeout 30s tg --url $gateway.url --token $root wait $process | from json
assert equal $outcome.error? null 'the process should not fail'
assert equal $outcome.exit 137 'the signal should end the process'
tg --url $gateway.url --token $root sandbox destroy $sandbox
