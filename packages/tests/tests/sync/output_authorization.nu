use ../../util/test.nu *

# Starting a failed pull must not grant access to a private object already on the destination.
let local_source = server spawn --name local-source
let root_token = random chars
let remote_destination = server spawn --cloud --name remote-destination --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	sync: { service: { request_ack_timeout: 0.2, retry: { backoff: 0.05, jitter: 0.05, max_delay: 0.2, max_retries: 2 } } },
}
let alice = tg --url $remote_destination.url login --raw --name alice | from json
let bob = tg --url $remote_destination.url login --raw --name bob | from json
let private = tg --url $remote_destination.url --token $alice.token put 'tg.file("private")' | referent node
tg --url $remote_destination.url --token $root_token index
failure (tg --url $remote_destination.url --token $bob.token get --local $private | complete) "Bob should initially lack access"
tg --url $remote_destination.url --token $bob.token remote put default $local_source.url

# Call the pull endpoint directly so the CLI does not first try to resolve the private object.
let socket = $remote_destination.url | str replace 'http+unix://' '' | url decode | path expand
let response = http post --max-time 10sec --raw --content-type application/json --headers { Accept: 'text/event-stream', Authorization: $'Bearer ($bob.token)' } --unix-socket $socket http://localhost/pull { nodes: [$private], source: 'remote' } | stream header
assert ($response.stream | str contains 'event: error') "the pull from the empty source should fail"
failure (tg --url $remote_destination.url --token $bob.token get --local $private | complete) "the failed pull must not grant access"
