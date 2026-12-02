use ../../util/test.nu *

# A runner manages its own remotes, and its configured remotes replace them when its server restarts.

let root = random chars
let local = server spawn --config {
	authentication: { root: { token: $root } },
	remotes: { default: { url: "http://localhost:9999" } },
}
let runner = tg --token $root runner create --local | from json
let token = tg --token $root runner token create --local $runner.data.id | from json

# Restart the server as the runner, with a configured remote.
server stop $local
open $local.config_path | upsert runner { id: $runner.data.id, remotes: { mirror: { url: "http://localhost:8888" } } } | to json | save -f $local.config_path
let local = server start $local
let list = { tg --token $token.token remote list --expand | from json | get data | select name url | sort-by name }
assert equal (do $list) [{ name: mirror, url: "http://localhost:8888" }] "the runner should have its configured remote"

# The runner puts and deletes its own remotes.
tg --token $token.token remote put extra "http://localhost:7777"
tg --token $token.token remote delete mirror
assert equal (do $list) [{ name: extra, url: "http://localhost:7777" }] "the runner should manage its own remotes"

# The root principal's remotes are unchanged.
let remotes = tg --token $root remote list --expand | from json | get data | select name url
assert equal $remotes [{ name: default, url: "http://localhost:9999" }] "the root principal's remotes should be unchanged"

# A restart restores the runner's configured remotes.
let local = server restart $local
assert equal (do $list) [{ name: mirror, url: "http://localhost:8888" }] "the restart should restore the runner's configured remote"
