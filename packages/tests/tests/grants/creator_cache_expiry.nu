use ../../util/test.nu *

# Creators retain control after the cache expires even with both searches disabled.
let token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { searches: false, cache: { ttl: 1 } } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let sandbox = tg --token $alice.token sandbox create --no-ttl --wait | referent node
let path = artifact { tangram.ts: 'export default async () => { await tg.sleep(30); }' }
let process = tg --token $alice.token run --wait --detach $'--sandbox=($sandbox)' $path | referent node
tg --token $token index
advance_time $local 2sec

failure (tg --token $bob.token process signal $process --signal KILL | complete)
failure (tg --token $bob.token sandbox destroy $sandbox | complete)
success (tg --token $alice.token process signal $process --signal KILL | complete)
success (tg --token $alice.token sandbox destroy $sandbox | complete)
