use ../../util/test.nu *

# Alice can grant Bob a nested file using the path from a cached directory.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } },
	verification: { permissions: { initial: false, final: false } },
}
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let headers = { Authorization: $'Bearer ($alice.token)', 'Content-Type': 'application/json' }
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "file": tg.file("hinted") }) })' | referent node
let dir = tg --token $token object children $root | from json | first | referent node
let file = tg --token $token object children $dir | from json | first | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
http get --max-time 10sec --headers $headers --unix-socket $socket $'http://localhost/objects/($root)' | ignore

# A bare ID and a path skipping the directory cannot establish access.
failure (tg --token $alice.token grant $bob.user.id object_subtree $file | complete)
failure (tg --token $alice.token grant --ancestor $root $bob.user.id object_subtree $file | complete)

# Supply the complete path in root-to-parent order and verify Bob can read the file.
tg --token $alice.token grant --ancestor $root --ancestor $dir $bob.user.id object_subtree $file | ignore
tg --token $token index
success (tg --token $bob.token get $file | complete)
