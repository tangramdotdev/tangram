use ../../util/test.nu *

# Restarting preserves responses until the configured URL or token changes.
let first = server spawn --name first
let second = server spawn --name second
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $first.url } } }
}
for server in [$first $second] {
	let blob = tg --url $server.url put 'tg.blob("hello")' | referent node
	tg --url $server.url tag example $blob
}
tg get --remote example | ignore
let local = server restart $local
success (tg get --remote --cached --no-ttl example | complete)

# Change only the URL.
server stop $local
open $local.config_path | upsert remotes.entries.default.url $second.url | to json | save -f $local.config_path
let local = server start $local
failure (tg get --remote --cached --no-ttl example | complete)
tg get --remote example | ignore
success (tg get --remote --cached --no-ttl example | complete)

# Change only the configured token.
server stop $local
open $local.config_path | upsert remotes.entries.default.token (random chars) | to json | save -f $local.config_path
let local = server start $local
failure (tg get --remote --cached --no-ttl example | complete)
