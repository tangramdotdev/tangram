use ../../util/test.nu *

let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } },
	verification: { permissions: { initial: false, final: false, max_ancestor_hints: 2 } },
}
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let alice = tg login --raw --name alice | from json
let headers = { Accept: 'application/json', Authorization: $'Bearer ($alice.token)' }

# Give Alice a subtree and read only the root to cache the permission on its child.
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "file": tg.file("hinted") }) })' | referent node
let dir = tg --token $token object children $root | from json | first | referent node
let file = tg --token $token object children $dir | from json | first | referent node
let blob = tg --token $token object children $file | from json | first | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
http get --max-time 10sec --headers $headers --unix-socket $socket $'http://localhost/objects/($root)' | ignore

# Ignore the entire overlong hint and reject a path that skips an edge.
for query in [
	$'ancestors[0]=($root)&ancestors[1]=($dir)&ancestors[2]=($file)'
	$'ancestors[0]=($dir)'
] {
	let result = http get --allow-errors --full --max-time 10sec --headers $headers --unix-socket $socket $'http://localhost/objects/($blob)?($query)'
	assert ($result.status != 200)
}

# A verified path from the cached directory permits the read without a graph search.
let query = $'ancestors[0]=($dir)&ancestors[1]=($file)'
let result = http get --max-time 10sec --headers $headers --unix-socket $socket $'http://localhost/objects/($blob)?($query)'
assert equal ($result.data.value.bytes | decode base64 | decode utf-8) hinted

# Reading the blob as another user requires that user's own cached permission.
let bob = tg login --raw --name bob | from json
let headers = { Accept: 'application/octet-stream', Authorization: $'Bearer ($bob.token)' }
let url = $'http://localhost/read?blob[node]=($blob)&blob[ancestors][0]=($dir)&blob[ancestors][1]=($file)'
let denied = http get --allow-errors --full --max-time 10sec --headers $headers --unix-socket $socket $url
assert ($denied.status != 200)
tg --token $token grant $bob.user.id object_subtree $root | ignore
tg --token $token index
http get --max-time 10sec --headers $headers --unix-socket $socket $'http://localhost/objects/($root)' | ignore
let bytes = http get --max-time 10sec --headers $headers --unix-socket $socket $url
assert equal ($bytes | decode utf-8) hinted
