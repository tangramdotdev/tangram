use ../../util/test.nu *

# A sandbox with a zero ttl whose offer to a runner is unanswered when the scheduler declares the runner dead is destroyed, because it cannot stay stopped.

let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true, runner_ttl: 3 },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
wait_for_log $runner 'the runner is ready to accept work'

# Hold the runner once it receives the offer of the boot of a sandbox with a zero ttl, and kill it before it answers.
let offer = checkpoint watch runner.control.offer_boot --url $runner.url
let sandbox = tg --url $remote.url --token $root_token sandbox create --ttl 0s | referent node
checkpoint wait $offer | ignore
let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid "the runner must exit"

# Advance the remote's clock past the runner ttl, so that the scheduler declares the runner dead with the offer unanswered.
let expired = checkpoint watch scheduler.runner.expired --params { runner: $created.data.id } --token $root_token --url $remote.url
advance_time $remote 4sec
checkpoint pass $expired | ignore
checkpoint unwatch $expired

# The sandbox is destroyed.
success (timeout 30s tg --url $remote.url --token $root_token sandbox status --until destroyed $sandbox | complete) "the sandbox should be destroyed"
assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) destroyed
