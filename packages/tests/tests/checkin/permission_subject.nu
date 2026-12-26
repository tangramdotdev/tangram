use ../../util/test.nu *

# A failed pull does not give other principals access through a dependency.
let source = server spawn --name source
let root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	sync: { service: { request_ack_timeout: 0.2, retry: { backoff: 0.05, jitter: 0.05, max_delay: 0.2, max_retries: 2 } } }
}
let alice = tg --url $local.url login --raw --name alice | from json
let bob = tg --url $local.url login --raw --name bob | from json
let dependency = tg --url $local.url --token $root put 'tg.file("private")' | referent node
tg --url $local.url --token $root index

# Alice requests a private dependency from a source that does not have it.
tg --url $local.url --token $alice.token remote put default $source.url
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let response = http post --raw --content-type application/json --headers { Accept: 'text/event-stream', Authorization: $'Bearer ($alice.token)' } --unix-socket $socket http://localhost/pull { nodes: [$dependency], source: 'remote' } | stream header
assert ($response.stream | str contains 'event: error')
let dependencies = [$dependency] | to json --raw
let path = artifact (file --xattrs { 'user.tangram.dependencies': $dependencies } 'wrapper')

# Checking in the wrapper grants no access to the dependency.
let args = [--url $local.url --token $bob.token checkin --no-watch --no-solve --no-lock --root $path]
tg ...$args | ignore
tg --url $local.url --token $root index
failure (tg --url $local.url --token $bob.token get --local $dependency | complete)

# Granting Alice access still does not grant Bob access.
tg --url $local.url --token $root grant $alice.user.id object_subtree $dependency
tg --url $local.url --token $root index --database
tg ...$args | ignore
tg --url $local.url --token $root index
failure (tg --url $local.url --token $bob.token get --local $dependency | complete)
