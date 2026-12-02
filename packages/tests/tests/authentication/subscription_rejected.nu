use ../../util/test.nu *
use ../../util/nats.nu *

skip_test --cloud

# A rejected invalidation subscription keeps authentication on the database path.
let nats = spawn_nats --config {
	authorization: {
		users: [{
			user: test,
			password: test,
			permissions: { publish: '>', subscribe: { deny: ['*.*.authentication.invalidate'] } },
		}],
	},
}
let root = random chars
let common = {
	advanced: { checkpoints: true },
	authentication: { cache: { ttl: 60 }, root: { token: $root }, users: { providers: { insecure: true } } },
	database: { index_queue: { wakeup_interval: 0.01 } },
	messenger: { kind: nats, password: test, url: $nats.url, username: test },
}
let instance = instance --cloud --primary-region a --regions [{ name: a }, { name: b }] --config $common
let a = server spawn --now '2026-01-01T00:00:00Z' --instance $instance --region a --name a --url (instance region url $instance a)
let b = server spawn --now '2026-01-01T00:00:00Z' --instance $instance --region b --name b --url (instance region url $instance b)
wait_for_log $a 'disabling authentication caching'
wait_for_log $b 'disabling authentication caching'
let runner = tg --url $a.url --token $root runner create | from json
let token = tg --url $a.url --token $root runner token create $runner.data.id | from json
assert equal (tg --url $b.url --token $token.token whoami) $runner.data.id
tg --url $a.url --token $root runner token delete $runner.data.id $token.id
assert equal (tg --url $b.url --token $token.token whoami) 'anonymous' 'the server cached authentication despite its rejected subscription'
# Correcting permissions restores subscription delivery and caching.
reload_nats $nats { authorization: { users: [{ user: test, password: test, permissions: { publish: '>', subscribe: '>' } }] } }
# Advance each server's clock past the resubscribe delay that follows its rejected subscription, and wait for it to resubscribe.
let readies = [$a $b] | each { |server| checkpoint enable authentication.cache.ready --token $root --url $server.url }
advance_times [$a $b] 1sec
$readies | each { |ready| checkpoint pass $ready; checkpoint disable $ready } | ignore
let token = tg --url $a.url --token $root runner token create $runner.data.id | from json
assert equal (tg --url $b.url --token $token.token whoami) $runner.data.id
let invalidated = checkpoint enable authentication.cache.invalidated --params { kind: token } --token $root --url $b.url
tg --url $a.url --token $root runner token delete $runner.data.id $token.id
checkpoint pass $invalidated | ignore
checkpoint disable $invalidated
assert equal (tg --url $b.url --token $token.token whoami) 'anonymous' 'the restored subscription did not invalidate the token'
stop_nats $nats
