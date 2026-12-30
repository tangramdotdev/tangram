use ../../util/test.nu *

# Alice's process and its output are in east.
let root = random chars
let instance = instance --cloud --primary-region east --regions [{ name: east } { name: west }] --config {
	cache: { kind: lmdb, map_size: 10_485_760 },
	checkout: { enabled: true },
	index: { kind: lmdb, map_size: 10_485_760 },
	multi_server: false,
	roles: [api indexer scheduler runner],
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}
let east = server spawn --instance $instance --region east --url (instance region url $instance east) --name east --now '2026-01-01T00:00:00Z'
let west = server spawn --instance $instance --region west --url (instance region url $instance west) --name west
let alice = tg --url $east.url login --raw --name alice | from json
let path = artifact { tangram.ts: 'export default () => tg.file("east");' }
let process = tg --url $east.url --token $alice.token build --location 'local(east)' --detach $path | referent node
let file = (tg --url $east.url --token $alice.token wait $process | from json).output.value | referent node
tg --url $east.url --token $root index

# Leave the file on the remote and let the permission cache expire.
let client = server spawn --name client --config {
	remotes: { entries: { default: { token: $alice.token, url: $east.url } } }
}
tg get --location 'remote(east)' $process | ignore
tg index
assert equal (tg ancestors $file --until process --until-remote default --json | from json) [[$process]]
advance_time $east 2hr
failure (tg --url $east.url --token $alice.token object get --location 'local(east)' $file | complete)

# Retrying with the process must still respect the requested region.
failure (tg get --location 'remote(west)' $file | complete)
success (tg get --location 'remote(east)' $file | complete)
