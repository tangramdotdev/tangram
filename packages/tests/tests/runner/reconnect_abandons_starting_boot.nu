use ../../util/test.nu *

# A runner whose scheduler declares it dead while a boot is still starting on it, and that then reconnects, abandons the boot without starting its process, so that the sandbox stays stopped and its process runs once in its next boot.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the sandbox pool'
}
let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true, runner_ttl: 3 },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	runner: { id: $created.data.id, remote: "default", sandbox_pool_size: 1, scheduler_ttl: 1, token: $created.token.token },
}
wait_for_log $runner 'the runner is ready to accept work'

# Create a command that appends a line to a file in the sandbox's persistent directory and prints it.
let module = '
	export function append() {
		return tg.command({
			args: ["-ec", "echo ran >> \"${TMPDIR:-/tmp}/log\"; while IFS= read -r line; do echo \"$line\"; done < \"${TMPDIR:-/tmp}/log\""],
			executable: "/bin/sh",
			host: tg.host.current,
		});
	}
'
let path = artifact { tangram.ts: $module }
let id = checkin push $remote $path --token $root_token
let command = tg --url $remote.url --token $root_token build $'($id)#append' | str trim

# Spawn the command in a new sandbox with a nonzero ttl, and hold the boot's task on the runner before it stores the boot's state, once the scheduler has handed the boot off to the runner and the runner has connected the boot's control stream.
let take = checkpoint watch runner.sandbox.pool.take --url $runner.url
let handoff = checkpoint watch scheduler.boot.handoff --token $root_token --url $remote.url
let connected = checkpoint watch sandbox.control.index.submitted --token $root_token --url $remote.url
let process = tg --url $remote.url --token $root_token spawn --sandbox --ttl 1h --no-tokens --verbose $command | from json | get process
let sandbox = tg --url $remote.url --token $root_token process get $process | from json | get sandbox
checkpoint wait $take | ignore
checkpoint pass $handoff | ignore
checkpoint unwatch $handoff
checkpoint pass $connected | ignore
checkpoint unwatch $connected

# Hold the runner's heartbeats, and advance the remote's clock past the runner ttl, so that the scheduler declares the runner dead and ends the boot while the runner keeps starting it.
let heartbeat = checkpoint watch runner.control.heartbeat.received --params { runner: $created.data.id } --token $root_token --url $remote.url
checkpoint wait $heartbeat | ignore
let expired = checkpoint watch scheduler.runner.expired --params { runner: $created.data.id } --token $root_token --url $remote.url
advance_time $remote 4sec
checkpoint pass $expired | ignore
checkpoint unwatch $expired
tg --url $remote.url --token $root_token index
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get data.status) stopped "the scheduler should stop the sandbox when it declares the runner dead"

# Let a heartbeat reach the scheduler, which does not acknowledge it, and advance the remote's clock past the runner's scheduler ttl, so that the runner's control connection ends and the runner connects again.
checkpoint continue $heartbeat 0
checkpoint wait $heartbeat | ignore
let connect = checkpoint watch scheduler.runner.connect --params { runner: $created.data.id } --token $root_token --url $remote.url
advance_time $remote 2sec
checkpoint unwatch $heartbeat
checkpoint pass $connect | ignore
checkpoint unwatch $connect

# Wait for the first heartbeat of the new connection, which the runner sends once it has handled the connection's header.
let heartbeat = checkpoint watch runner.control.heartbeat.received --params { runner: $created.data.id } --token $root_token --url $remote.url
checkpoint pass $heartbeat | ignore
checkpoint unwatch $heartbeat

# Let the boot's task continue.
checkpoint unwatch $take

# The process fails without running, and the sandbox is stopped.
let outcome = timeout 60s tg --url $remote.url --token $root_token wait $process | from json
assert ($outcome.exit != 0) "the process should fail"
tg --url $remote.url --token $root_token index
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get data.status) stopped "the sandbox should stay stopped"

# The sandbox starts again, and the command runs once in it.
success (timeout 60s tg --url $remote.url --token $root_token sandbox start --wait $sandbox | complete) "the start should succeed"
let output = timeout 60s tg --url $remote.url --token $root_token run --no-tokens $'--sandbox=($sandbox)' $command | complete
success $output "the run should succeed"
assert equal ($output.stdout | lines) [ran] "the command should run once"
let data = tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get data
assert equal $data.status started "the sandbox should be started"
assert equal $data.boot 1 "the sandbox should be at its second boot"
