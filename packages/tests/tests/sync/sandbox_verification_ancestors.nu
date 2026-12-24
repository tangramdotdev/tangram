use ../../util/test.nu *

# Read a sandbox through its owning group without a permission search.
let token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
}
let team = tg --url $remote.url --token $token group create team | from json
let sandbox = tg --url $remote.url --token $token sandbox create --group team --no-network | referent node
tg --url $remote.url --token $token sandbox destroy $sandbox | ignore
tg --url $remote.url --token $token wait $sandbox | ignore
tg --url $remote.url --token $token grant $alice.user.id read $team.id | ignore
tg --url $remote.url --token $token index
tg --url $remote.url --token $alice.token group get team | ignore

failure (tg --url $local.url pull $sandbox | complete)
success (tg --url $local.url pull $'($sandbox)?ancestors[0]=($team.id)' | complete)
assert equal (tg --url $local.url sandbox get --local $sandbox | from json | get status) destroyed
