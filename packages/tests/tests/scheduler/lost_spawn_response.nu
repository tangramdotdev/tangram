use ../../util/test.nu *
use ../../util/nats.nu *

# A messaging outage just after a runner starts a process must not end the process later.
let nats = spawn_nats
let root = random chars
let common = {
	checkpoints: true, multi_server: true,
	authentication: { root: { token: $root } },
	messenger: { kind: nats, url: $nats.url },
	scheduler: { runner_ttl: 300 },
}
let instance = instance --cloud --config $common
let gateway = server spawn --instance $instance --name gateway --config { roles: [api] }
server spawn --instance $instance --name scheduler --config { roles: [api indexer scheduler] } | ignore
let created = tg --url $gateway.url --token $root runner create | from json
let runner = server spawn --name runner --config {
	control: { stream_inbox_time_to_live: 1 },
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $gateway.url } } },
	runner: { id: $created.data.id, remote: "default", scheduler_ttl: 300, token: $created.token.string },
}
let path = artifact {
	tangram.ts: '
		export function work() {
			return tg.command({ args: ["-ec", "while :; do :; done"], executable: "/bin/sh", host: tg.host.current });
		}
	',
}
let id = checkin push $gateway $path --token $root
let command = tg --url $gateway.url --token $root build $'($id)#work'
let sandbox = tg --url $gateway.url --token $root sandbox create --wait | referent node

# Hold the runner just before it answers the spawn, and stop NATS for longer than the 10 second service ttl.
let signal = checkpoint watch runner.process.index.signal --url $runner.url
let process = timeout 30s tg --url $gateway.url --token $root spawn --raw $'--sandbox=($sandbox)' $command | from json | get process
checkpoint wait $signal | ignore
stop_nats $nats
checkpoint unwatch $signal
# Real time must pass for the service attempt to expire.
sleep 13sec
spawn_nats --listen-port $nats.port | ignore

# Wait past the runner's one second inbox ttl, and restart the gateway.
# Real time must pass for the runner inbox entry to expire.
sleep 2sec
assert equal (tg --url $gateway.url --token $root process get $process | from json | get status) started
let pid = server_pid $gateway.directory
kill --signal 9 $pid
wait_for_exit $pid
let gateway = server start $gateway
# Allow real time for the runner to reconnect and the scheduler to retry.
sleep 8sec
let data = tg --url $gateway.url --token $root process get $process | from json
assert equal $data.status started 'the healthy process must keep running'
tg --url $gateway.url --token $root sandbox destroy $sandbox
