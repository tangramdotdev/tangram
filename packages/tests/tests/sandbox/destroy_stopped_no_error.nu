use ../../util/test.nu *

# A destroy of a stopped sandbox on a remote runner records no error.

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
let url = $remote.url

let sandbox = tg --url $url --token $root_token sandbox create --wait | referent node
tg --url $url --token $root_token sandbox stop --wait $sandbox
tg --url $url --token $root_token sandbox destroy --wait $sandbox
let data = tg --url $url --token $root_token sandbox get $sandbox | from json
assert equal $data.status destroyed "the sandbox should be destroyed"
assert equal ($data.error? | to json --raw) "null" "the destroyed sandbox should have no error"
