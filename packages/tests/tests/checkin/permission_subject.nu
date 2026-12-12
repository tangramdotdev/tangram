use ../../util/test.nu *

# A dependency token with a subject authorizes checkin only to the extent of that subject's permissions.
let source = server spawn --name source
let root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	sync: { service: { request_ack_timeout: 0.2, retry: { backoff: 0.05, jitter: 0.05, max_delay: 0.2, max_retries: 2 } } }
}
let alice = tg --url $local.url login --verbose --name alice | from json
let bob = tg --url $local.url login --verbose --name bob | from json
let dependency = tg --url $local.url --token $root put --no-tokens 'tg.file("private")' | referent node
tg --url $local.url --token $root index

# Alice obtains a token for the dependency from the header of a pull that fails.
tg --url $local.url --token $alice.token remote put default $source.url
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let response = http post --raw --content-type application/json --headers { Authorization: $'Bearer ($alice.token)' } --unix-socket $socket http://localhost/pull { nodes: [$dependency], source: 'remote' } | stream header
assert ($response.stream | str contains 'event: error')
let dependencies = $response.header.nodes | to json --raw
let path = artifact (file --xattrs { 'user.tangram.dependencies': $dependencies } 'wrapper')

# Bob can check in the wrapper, but the token cannot yet give him access to its dependency.
let args = [--url $local.url --token $bob.token checkin --no-watch --no-solve --no-lock --root $path]
tg ...$args | ignore
tg --url $local.url --token $root index
failure (tg --url $local.url --token $bob.token get --local $dependency | complete)

# Once Alice has permission, the same token should suffice.
tg --url $local.url --token $root grant $alice.user.id object_subtree $dependency
tg --url $local.url --token $root index --database
tg ...$args | ignore
tg --url $local.url --token $root index
success (tg --url $local.url --token $bob.token get --local $dependency | complete)
