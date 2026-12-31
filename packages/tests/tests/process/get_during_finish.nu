use ../../util/test.nu *

# A Finish request must not block the response to a Get on the same process control stream.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	checkpoints: true,
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let path = artifact { tangram.ts: 'export default () => "done";' }
let finish = checkpoint watch process.control.finish --url $remote.url --token $root_token
let process = tg --url $remote.url --token $root_token build --detach $path | referent node
checkpoint wait $finish | ignore

# The index does not have the finished write yet. Only the runner can answer.
let published = checkpoint watch process.control.response.published --params { kind: get, process: $process } --url $remote.url --token $root_token
let url = $remote.url
let read = job spawn {
	let id = job id
	timeout 10s tg --url $url --token $root_token wait $process | complete | job send --tag $id 0
}
checkpoint pass $published --timeout 8sec | ignore
checkpoint unwatch $published
let result = job recv --tag $read --timeout 10sec
success $result
assert equal ($result.stdout | from json | get output) 'done'
checkpoint unwatch $finish
