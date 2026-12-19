use ../../util/test.nu *

# A status notification restarts a read whose control result is stalled.
let local_owner = server spawn --name local-owner --config {
	advanced: { checkpoints: true },
	control: { read_timeout: 60 },
	roles: [api indexer scheduler],
	sandbox: { status_wakeup_interval: 3600 },
}
let created = tg --url $local_owner.url runner create | from json
let runner = server spawn --name runner --config {
	remotes: { default: { trusted: true, url: $local_owner.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.token },
}
let sandbox = tg --url $local_owner.url sandbox create --no-tokens | referent node
tg --url $local_owner.url index
let watch = tg --url $local_owner.url checkpoint watch sandbox.get.control | from json | get watch
let reader = job spawn {
	let job_id = job id
	let output = timeout 10s tg --url $local_owner.url sandbox get $sandbox | complete
	$output | job send --tag $job_id 0
}
tg --url $local_owner.url checkpoint wait --timeout 10s sandbox.get.control $watch | ignore
tg --url $runner.url sandbox destroy $sandbox
let output = job recv --tag $reader --timeout 15sec
success $output
assert equal ($output.stdout | from json | get data.status) destroyed
tg --url $local_owner.url checkpoint unwatch sandbox.get.control $watch
