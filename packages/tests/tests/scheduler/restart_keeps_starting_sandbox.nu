use ../../util/test.nu *
use ../../util/nats.nu *

# An acknowledged sandbox survives a scheduler restart before its runner records the boot.
let nats = spawn_nats
let root = random chars
let common = {
	checkpoints: true, multi_server: true,
	authentication: { root: { token: $root } },
	messenger: { kind: nats, url: $nats.url },
	scheduler: { runner_ttl: 300 },
}
let instance = instance --cloud --config $common

# Start a gateway that the runner connects through, a scheduler, and a runner.
let gateway = server spawn --instance $instance --name gateway --config { roles: [api] }
let scheduler = server spawn --instance $instance --name scheduler --config { roles: [api indexer scheduler] }
let created = tg --url $gateway.url --token $root runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $gateway.url } } },
	runner: { id: $created.data.id, remote: default, scheduler_ttl: 1, token: $created.token.string },
}
wait_for_log $runner 'the runner is ready to accept work'

let path = artifact {
	tangram.ts: '
		export function hello() {
			return tg.command({ args: ["-ec", "echo hello"], executable: "/bin/sh", host: tg.host.current });
		}
	',
}
let id = checkin push $gateway $path --token $root
let command = tg --url $gateway.url --token $root build $'($id)#hello'

# Let the scheduler acknowledge the create while the runner's first write is held.
let connect = checkpoint watch sandbox.control.connect --token $root --url $gateway.url
let sandbox = tg --url $gateway.url --token $root sandbox create | referent node
checkpoint wait $connect | ignore

# Hold the runner's next connection, and crash the scheduler after the create returns.
let connection = checkpoint watch runner.connection.start --token $root --url $gateway.url --params { runner: $created.data.id }
let pid = server_pid $scheduler.directory
kill --signal 9 $pid
wait_for_exit $pid "the scheduler must exit"
let scheduler = server start $scheduler

# Let the runner report the boot to the restarted scheduler.
let added = checkpoint watch scheduler.runner.added --token $root --url $scheduler.url --params { runner: $created.data.id }
checkpoint unwatch $connection
checkpoint pass $added | ignore
checkpoint unwatch $added

# Start the boot and run a process in the same sandbox through the restarted scheduler.
checkpoint unwatch $connect
success (timeout 60s tg --url $gateway.url --token $root sandbox status $sandbox --until started | complete) "the sandbox should start"
let output = timeout 60s tg --url $gateway.url --token $root run $'--sandbox=($sandbox)' $command | complete
success $output 'the scheduler should accept a spawn into the sandbox'
assert ($output.stdout | str contains 'hello')

stop_nats $nats
