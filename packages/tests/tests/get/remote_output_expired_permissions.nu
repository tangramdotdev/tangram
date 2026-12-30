use ../../util/test.nu *

# Get a file by its bare ID after the remote's cached permissions expire.
let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let path = artifact { tangram.ts: 'export default () => tg.directory({ file: tg.file("hello") });' }
let process = tg --url $remote.url --token $alice.token build --detach $path | referent node
let directory = (tg --url $remote.url --token $alice.token wait $process | from json).output.value | referent node
tg --url $remote.url --token $root_token index

# Cache the process and directory locally, leaving the file on the remote.
let local = server spawn --name local --config {
	remotes: { entries: {
		default: { token: $alice.token, url: $remote.url }
		other: { token: $alice.token, url: $remote.url }
	} }
}
tg get --remote=default $process | ignore
let file = tg object children $directory | from json | first | referent node
tg index
failure (tg get --local $file | complete)

# Alice can read the file on the remote before the permission cache expires.
let expected = tg --url $remote.url --token $alice.token get $file
advance_time $remote 2hr

# A different remote with the same credentials must not receive the cached process path.
failure (tg get --remote=other $file | complete)
assert equal (tg get $file) $expected
