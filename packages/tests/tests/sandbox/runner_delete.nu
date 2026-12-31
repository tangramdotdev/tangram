use ../../util/test.nu *

# Deleting a runner destroys its stopped sandboxes, because no runner can report them anymore.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}

let sandbox = tg --url $remote.url --token $root_token sandbox create | referent node
tg --url $remote.url --token $root_token sandbox stop --wait $sandbox
tg --url $remote.url --token $root_token runner delete $created.data.id

assert equal (tg --url $remote.url --token $root_token sandbox get $sandbox | from json | get status) destroyed
