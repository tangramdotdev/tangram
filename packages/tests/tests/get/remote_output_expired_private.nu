use ../../util/test.nu *

# Alice owns the remote process and its output.
let token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
}
let alice = tg login --raw --name alice | from json
let path = artifact { tangram.ts: 'export default () => tg.directory({ a: tg.file("first"), b: tg.file("second") });' }
let process = tg --token $alice.token build --detach $path | referent node
let directory = (tg --token $alice.token wait $process | from json).output.value | referent node
let files = tg --token $token object children $directory | from json | each { referent node }
let file = $files.0
tg --token $token index

# Cache the process and directory locally. The local user can read only the process.
let root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
}
tg --token $root get -r $process | ignore
tg --token $root get -r $directory | ignore
let user = tg login --raw --name user | from json
tg --token $user.token remote put default $remote.url
tg --token $user.token login --remote=default --name alice | ignore
tg --token $root index
tg --token $root grant $user.user.id process_node $process | ignore
tg --token $root index
advance_time $remote 2hr

# All three operations skip the path through the private directory.
assert equal (tg --token $root ancestors $file --until process --json | from json) [[$process $directory]]
success (tg --token $user.token get --local $process | complete)
assert equal (tg --token $user.token ancestors $file --until process --json | from json) []
failure (tg --token $user.token get -r $file | complete)
failure (tg --token $user.token pull --eager $files.1 | complete)

# Grant access to the output locally and retry with the same remote credentials.
tg --token $root grant $user.user.id process_node_output_objects $process | ignore
tg --token $root index
assert equal (tg --token $user.token ancestors $file --until process --json | from json) [[$process $directory]]
success (tg --token $user.token get -r $file | complete)
advance_time $remote 2hr
success (tg --token $user.token pull --eager $files.1 | complete)
