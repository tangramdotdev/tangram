use ../../util/test.nu *

# Resolve and load a file using only a cached permission on its parent.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let alice = tg login --raw --name alice | from json
let headers = { Accept: 'application/json', Authorization: $'Bearer ($alice.token)' }
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "file": tg.file("export default 42;") }) })' | referent node
let dir = tg --token $token object children $root | from json | first | referent node
let file = tg --token $token object children $dir | from json | first | referent node
tg --token $token grant $alice.user.id object_subtree $root | ignore
tg --token $token index
http get --headers $headers --unix-socket $socket $'http://localhost/objects/($root)' | ignore

let denied = http get --allow-errors --full --headers $headers --unix-socket $socket $'http://localhost/objects/($file)'
assert ($denied.status != 200)
let reference = $'($file)?ancestors[0]=($dir)'
let body = { import: { kind: typescript, reference: $reference } } | to json --raw
let output = http post --content-type application/json --headers $headers --unix-socket $socket http://localhost/modules/resolve $body
let body = { module: $output.module } | to json --raw
let loaded = http post --content-type application/json --headers $headers --unix-socket $socket http://localhost/modules/load $body
assert equal $loaded.text 'export default 42;'
