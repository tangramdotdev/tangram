use ../../util/test.nu *
use ../../util/nats.nu *

# A process survives the restart of its scheduler with the default ttls, because its runner gives up on the old scheduler and reports to the new one before the new one declares the runner dead.
let nats = spawn_nats
let root = random chars
let common = {
	authentication: { root: { token: $root } },
	checkpoints: true,
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	messenger: { kind: nats, url: $nats.url },
	multi_server: true,
	scheduler: { durable: true },
}
let now = '2026-01-01T00:00:00Z'
let instance = instance --cloud --config $common
let gateway = server spawn --instance $instance --name gateway --now $now --config { roles: [api] }
let scheduler = server spawn --instance $instance --name scheduler --now $now --config { roles: [api indexer scheduler] }
let created = tg --url $gateway.url --token $root runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $gateway.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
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
let process = timeout 30s tg --url $gateway.url --token $root spawn --raw $'--sandbox=($sandbox)' $command | from json | get process
timeout 30s tg --url $gateway.url --token $root process status --until started $process | ignore
tg --url $gateway.url --token $root index

# Restart the scheduler, and let the gateway forward heartbeats that the old scheduler never answers.
let pid = server_pid $scheduler.directory
kill --signal 9 $pid
wait_for_exit $pid
let heartbeat = checkpoint watch runner.control.heartbeat.received --params { runner: $created.data.id } --token $root --url $gateway.url
let first = checkpoint pass $heartbeat
checkpoint pass $heartbeat --after $first.hit | ignore
checkpoint unwatch $heartbeat
let scheduler = server start $scheduler

# Advance both clocks by half of the time that the new scheduler gives the runner, by which the runner must report to it.
let added = checkpoint watch scheduler.runner.added --params { runner: $created.data.id } --token $root --url $scheduler.url
advance_times [$gateway $scheduler] 5sec
checkpoint pass $added | ignore
checkpoint unwatch $added

# Advance past the time that the new scheduler gives the runner, with a heartbeat between, so that the runner stays alive.
let heartbeat = checkpoint watch runner.control.heartbeat.received --params { runner: $created.data.id } --token $root --url $gateway.url
let first = checkpoint pass $heartbeat
checkpoint pass $heartbeat --after $first.hit | ignore
checkpoint unwatch $heartbeat
advance_times [$gateway $scheduler] 6sec

# The process still runs, so that the signal is what ends it.
success (timeout 30s tg --url $gateway.url --token $root signal --signal KILL $process | complete) 'the process should receive the signal'
let outcome = timeout 30s tg --url $gateway.url --token $root wait $process | from json
assert equal $outcome.error? null 'the process should not fail'
assert equal $outcome.exit 137 'the signal should end the process'
tg --url $gateway.url --token $root sandbox destroy $sandbox
