use ../../util/test.nu *

# An anonymous client owns no remotes, so it lists none, and a request that names a remote fails to find it.

let remote = server spawn --name remote
let root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } },
	remotes: { default: { url: $remote.url } },
}

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

# The root principal owns the configured remote.
let default = tg --token $root remote get default | from json
assert equal $default.url $remote.url 'the root principal should own the configured remote'

# An anonymous client lists no remotes.
let output = do $anonymous { tg remote list }
success $output 'an anonymous client should list remotes'
assert equal ($output.stdout | from json) [] 'an anonymous client should own no remotes'

# An anonymous request that names a remote fails to find it.
let id = tg --token $root put 'tg.file("hello")' | referent node
let output = do $anonymous { tg get --remote=default $id }
failure $output 'an anonymous request that names a remote should fail'
assert ($output.stderr | str contains 'failed to find the remote') $'the request should fail to find the remote: ($output.stderr)'
