use ../../util/test.nu *

# Sandbox node permission permits get, status, and listing processes.
let local = server spawn --name local --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { users: { providers: { insecure: true } } },
	runner: { process_state_ttl: 60, sandbox_state_ttl: 60 },
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let sandbox = tg --url $local.url --token $alice.token sandbox create --no-network | referent node
let other = tg --url $local.url --token $alice.token sandbox create --no-network | referent node
let path = artifact { tangram.ts: 'export default () => tg.file("sandbox-read");' }
let process = tg --url $local.url --token $alice.token spawn $'--sandbox=($sandbox)' $path | referent node | split row '?' | first
tg --url $local.url --token $alice.token wait $process | ignore
tg --url $local.url --token $alice.token index
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
failure (tg --url $local.url --token $bob.token sandbox get $sandbox | complete)
tg --token $alice.token grant $bob.user.id sandbox_node $sandbox
tg --token $alice.token index --database
success (tg --url $local.url --token $bob.token sandbox get $sandbox | complete)
# The sandbox grant does not authorize reading the processes.
let listing = http get --raw --max-time 10sec --unix-socket $socket --headers { Accept: 'text/event-stream', Authorization: $'Bearer ($bob.token)' } $'http://localhost/sandboxes/($sandbox)/processes?timeout=0'
let processes = $listing | lines | where { $in starts-with 'data: ' } | each { str substring 6.. | from json } | get data | flatten
assert equal $processes [$process]
failure (tg --url $local.url --token $bob.token process get $'($process)' | complete)
let status = http get --raw --max-time 10sec --unix-socket $socket --headers { Accept: 'text/event-stream', Authorization: $'Bearer ($bob.token)' } $'http://localhost/sandboxes/($sandbox)/status?timeout=0'
assert ($status | str contains 'started')
let denied = http get --allow-errors --full --max-time 10sec --unix-socket $socket --headers { Authorization: $'Bearer ($bob.token)' } $'http://localhost/sandboxes/($other)/status?timeout=0'
assert equal $denied.status 404
# Also read through a remote configured for Bob.
let local_client = server spawn --name local-client --config { remotes: { entries: { default: { url: $local.url, token: $bob.token } } } }
let local_client_socket = $local_client.url | str replace 'http+unix://' '' | url decode | path expand
let remote_query = 'location=remote'
let remote = http get --max-time 10sec --unix-socket $local_client_socket $'http://localhost/sandboxes/($sandbox)?($remote_query)'
assert equal $remote.data.id $sandbox
let status = http get --raw --headers { Accept: 'text/event-stream' } --max-time 10sec --unix-socket $local_client_socket $'http://localhost/sandboxes/($sandbox)/status?timeout=0&($remote_query)'
assert ($status | str contains 'started')
tg --url $local.url --token $alice.token sandbox destroy $sandbox
tg --url $local.url --token $alice.token sandbox wait $sandbox | ignore
success (tg --url $local.url --token $bob.token sandbox wait $sandbox | complete)
let listing = http get --raw --max-time 10sec --unix-socket $socket --headers { Accept: 'text/event-stream', Authorization: $'Bearer ($bob.token)' } $'http://localhost/sandboxes/($sandbox)/processes'
let processes = $listing | lines | where { $in starts-with 'data: ' } | each { str substring 6.. | from json } | get data | flatten
assert equal $processes [$process]

tg --url $local.url --token $alice.token sandbox destroy $other
