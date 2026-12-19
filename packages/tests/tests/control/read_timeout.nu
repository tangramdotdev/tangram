use ../../util/test.nu *

# A sandbox read falls back to the index when control cannot answer within the configured deadline.
let local_owner = server spawn --name local-owner --config {
	advanced: { checkpoints: true },
	control: { read_timeout: 0.25 },
	roles: [api indexer scheduler],
	sandbox: { status_wakeup_interval: 0.05 },
}
let created = tg --url $local_owner.url runner create | from json
let runner = server spawn --name runner --config {
	remotes: { default: { trusted: true, url: $local_owner.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.token },
}
let sandbox = tg --url $local_owner.url sandbox create --no-tokens | referent node
tg --url $local_owner.url index
let watch = tg --url $local_owner.url checkpoint watch sandbox.control.request | from json | get watch
let reader = job spawn {
	let job_id = job id
	let output = timeout 5s tg --url $local_owner.url sandbox get $sandbox | complete
	$output | job send --tag $job_id 0
}
tg --url $local_owner.url checkpoint wait --timeout 5s sandbox.control.request $watch | ignore
let output = job recv --tag $reader --timeout 10sec
success $output
assert equal ($output.stdout | from json | get data.status) started
tg --url $local_owner.url checkpoint unwatch sandbox.control.request $watch
tg --url $local_owner.url sandbox destroy $sandbox
