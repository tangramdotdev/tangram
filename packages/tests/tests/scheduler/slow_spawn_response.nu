use ../../util/test.nu *
use ../../util/nats.nu *

# An accepted spawn stays pending beyond the request timeout when its runner and scheduler use different API servers.
let nats = spawn_nats
let root = random chars
let common = {
	checkpoints: true, multi_server: true,
	authentication: { root: { token: $root } },
	messenger: { kind: nats, url: $nats.url },
	scheduler: { runner_ttl: 300 },
}
let instance = instance --cloud --config $common

# Start a gateway that the runners connect through, and a scheduler.
let gateway = server spawn --instance $instance --name gateway --config { roles: [api] }
let scheduler = server spawn --instance $instance --name scheduler --config { roles: [api indexer scheduler], control: { request_timeout: 1, request_retry: { max_retries: 0 } } }
let created = tg --url $gateway.url --token $root runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $gateway.url } } },
	runner: { id: $created.data.id, remote: "default", scheduler_ttl: 1, token: $created.token.string },
}

let path = artifact {
	tangram.ts: '
		export function hello() {
			return tg.command({ args: ["-ec", "echo hello"], executable: "/bin/sh", host: tg.host.current });
		}
	',
}
let id = checkin push $gateway $path --token $root
let command = tg --url $gateway.url --token $root build $'($id)#hello'
let sandbox = tg --url $gateway.url --token $root sandbox create --wait | referent node

# Hold the response past the configured one-second timeout while the runner holds the accepted process.
let accepted = checkpoint watch runner.process.accepted --params { sandbox: $sandbox } --url $runner.url
let process = timeout 30s tg --url $gateway.url --token $root spawn --raw $'--sandbox=($sandbox)' $command | from json | get process
checkpoint wait $accepted | ignore
# Real time must pass for the scheduler’s one-second delivery timeout to expire.
sleep 1500ms
checkpoint unwatch $accepted
let outcome = timeout 30s tg --url $gateway.url --token $root wait $process | from json
assert equal $outcome.exit 0 'the slow response must not fail the process'
tg --url $gateway.url --token $root sandbox destroy $sandbox
