use ../../util/test.nu *

# With encryption keys configured, secrets are created and read, and a server restarted with a rotated key list still reads old values and encrypts new ones with the new key.

let keys = mktemp -d
random chars --length 64 | str replace --all --regex '[^0-9a-f]' '0' | save ($keys | path join a)
(0..31 | each { 'ab' } | str join) | save ($keys | path join b)

let config = {
	authentication: { users: { providers: { insecure: true } } },
	secrets: { keys: [{ id: a, path: ($keys | path join a) }] },
}
let local = server spawn --busybox --config $config
let alice = tg login --verbose --name alice | from json
tg --token $alice.token group create team
"old" | tg --token $alice.token secret create team/old | ignore
assert equal (tg --token $alice.token secret read team/old) "old" "an encrypted secret should be read"

# Restart the server with the new key first.
server stop $local
open $local.config_path | upsert secrets.keys [{ id: b, path: ($keys | path join b) }, { id: a, path: ($keys | path join a) }] | to json | save -f $local.config_path
server start $local
assert equal (tg --token $alice.token secret read team/old) "old" "a value encrypted with a previous key should be read"
"new" | tg --token $alice.token secret create team/new | ignore
assert equal (tg --token $alice.token secret read team/new) "new" "a value encrypted with the new key should be read"

# Restart the server without the old key, so that only the new value can be read.
server stop $local
open $local.config_path | upsert secrets.keys [{ id: b, path: ($keys | path join b) }] | to json | save -f $local.config_path
server start $local
assert equal (tg --token $alice.token secret read team/new) "new" "a value encrypted with a configured key should be read"
let output = tg --token $alice.token secret read team/old | complete
failure $output "a value encrypted with a key that is not configured should not be read"
