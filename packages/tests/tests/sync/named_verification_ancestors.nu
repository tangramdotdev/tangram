use ../../util/test.nu *

# Pull a nested group using only a cached permission on its root.
let token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { searches: false } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
}
let team = tg --url $remote.url --token $token group create team | from json
let project = tg --url $remote.url --token $token group create team/project | from json
tg --url $remote.url --token $token grant $alice.user.id read $team.id | ignore
tg --url $remote.url --token $token index
tg --url $local.url pull $team.id | ignore

failure (tg --url $local.url pull $project.id | complete)
tg --url $local.url pull $'($project.id)?ancestors[0]=($team.id)' | ignore
assert equal (tg --url $local.url group get --local team/project | from json | get id) $project.id

# Bypass reference resolution so it cannot cache a read of the second group.
let sibling = tg --url $remote.url --token $token group create team/sibling | from json
tg --url $remote.url --token $token index
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let node = { node: $sibling.id, ancestors: [$team.id] }
let response = http post --max-time 15sec --raw --headers { Accept: 'text/event-stream' } --content-type application/json --unix-socket $socket http://localhost/pull { nodes: [$node] } | stream header
assert ($response.stream | str contains 'event: output')
assert not ($response.stream | str contains 'event: error')
assert equal (tg --url $local.url group get --local team/sibling | from json | get id) $sibling.id
