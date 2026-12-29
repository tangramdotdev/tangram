use ../../util/test.nu *

# Only destroyed sandbox get responses can be served from the response cache for the principal.

let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}

let sandbox = tg --url $remote.url sandbox create --wait --no-network | referent node

let output = tg --url $local.url get --raw $sandbox | from json | get value
assert equal $output.data.id $sandbox
assert equal $output.location remote
assert equal $output.data.status started

failure (tg --url $local.url sandbox get --cached $sandbox | complete)

tg --url $remote.url sandbox destroy $sandbox
timeout 10s tg --url $remote.url sandbox wait $sandbox | ignore
tg --url $remote.url index
let output = tg --url $local.url get --raw $sandbox | from json | get value
assert equal $output.data.status destroyed

let pid = server_pid $remote.directory
kill --signal 2 $pid
wait_for_exit $pid "the remote should stop"

let cached = tg --url $local.url get --cached --raw $sandbox | from json | get value
assert equal $cached.data.id $sandbox
assert equal $cached.location remote
assert equal $cached.data.status destroyed
