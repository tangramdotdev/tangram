use ../../util/test.nu *

# A destroy of a stopped sandbox whose server crashes after it records the destruction and before the runner removes the sandbox's directory finishes when the runner next reports its stopped sandboxes, without another destroy.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", stopped_sandbox_interval: 1, token: $created.token.string },
}

# Create a sandbox, and stop it.
let sandbox = tg --url $remote.url --token $root_token sandbox create --wait | referent node
tg --url $remote.url --token $root_token sandbox stop --wait $sandbox

# Destroy the sandbox, and kill the server after it records the destruction and before it hands the removal of the sandbox's directory to the scheduler.
let remove = checkpoint watch sandbox.destroy.remove --params { sandbox: $sandbox } --token $root_token --url $remote.url
let url = $remote.url
job spawn {
	tg --url $url --token $root_token sandbox destroy $sandbox | complete | ignore
} | ignore
checkpoint wait $remove | ignore
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid

# Start the server again. The sandbox is destroyed once the runner connects again and its scheduler removes the directory through it.
let remote = server start $remote
success (timeout 30s tg --url $remote.url --token $root_token sandbox status --until destroyed $sandbox | complete) "the sandbox should be destroyed without another destroy"
