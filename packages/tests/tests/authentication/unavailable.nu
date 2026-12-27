use ../../util/test.nu *

# Present a runner token that requires a database lookup to a server whose Postgres connection is refused.
let root = random chars
let local = server spawn --name local --config { authentication: { root: { token: $root } } }
let runner = tg --url $local.url --token $root runner create | from json
let connection = { url: $'postgres://test@127.0.0.1:(port)/test' }
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root } }
	database: { kind: postgres, read: $connection, write: $connection }
	remotes: { entries: null }
	roles: [api indexer]
}
let socket = $remote.url | str replace 'http+unix://' '' | url decode | path expand
let headers = { Authorization: $'Bearer ($runner.token.string)' }
let response = http post --allow-errors --full --max-time 10sec --unix-socket $socket --headers $headers http://localhost/processes/control ''
assert equal $response.status 503
assert equal $response.body.kind unavailable

# Looking up the default remote needs the database even when the root token authenticates locally.
let headers = { Authorization: $'Bearer ($root)' }
let response = http get --allow-errors --full --max-time 10sec --unix-socket $socket --headers $headers http://localhost/whoami
assert equal $response.status 503
assert equal $response.body.kind unavailable

# An explicit local request skips the lookup.
assert equal (tg --url $remote.url --token $root whoami --local) root
