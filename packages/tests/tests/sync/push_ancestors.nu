use ../../util/test.nu *

# Push a blob through a cached directory without reading its parent file.
let remote = server spawn --name remote
let token = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } },
	verification: { permissions: { initial: false, final: false } },
}
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let alice = tg login --raw --name alice | from json
tg --token $alice.token remote put default $remote.url
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "file": tg.file("hinted") }) })' | referent node
let dir = tg --token $token object children $root | from json | first | referent node
let file = tg --token $token object children $dir | from json | first | referent node
let blob = tg --token $token object children $file | from json | first | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
let headers = { Accept: 'application/json', Authorization: $'Bearer ($alice.token)' }
http get --max-time 10sec --headers $headers --unix-socket $socket $'http://localhost/objects/($root)' | ignore

# The directory is cached, but only a complete path proves access to the blob.
let headers = $headers | update Accept 'text/event-stream'
for ancestors in [[$dir] [$dir $file]] {
	let arg = { source: 'local', nodes: [{ node: $blob, ancestors: $ancestors }] }
	let response = http post --raw --max-time 20sec --content-type application/json --unix-socket $socket --headers $headers 'http://localhost/push' $arg
	let failed = $response | stream header | get stream | str contains 'event: error'
	assert equal $failed (($ancestors | length) == 1)
}
assert equal (tg --url $remote.url read $blob) hinted
