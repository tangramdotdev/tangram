use ../../util/test.nu *

# The same process proof recovers the remote output and child tokens from the local index.
let remote = server spawn --now 2026-01-01T00:00:00Z --name remote
let builder = server spawn --now 2026-01-01T00:00:00Z --name builder --config { remotes: { default: { url: $remote.url } } }
let root = random chars
let local = server spawn --now 2026-01-01T00:00:00Z --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	remotes: { default: { url: $remote.url } }
}
let path = artifact {
	tangram.ts: '
		export function child() { return "child"; }
		export default async function () {
			await tg.build(child);
			return tg.directory({ lib: tg.directory({}) });
		}
	'
}
let process = tg --url $builder.url build --remote --detach $path
let reader = tg login --verbose --name reader | from json
tg --token $reader.token remote put default $remote.url
tg --token $root wait $process
advance_time $remote 2sec
tg --token $root process get $process
let id = $process | referent node
tg --token $root grant $reader.user.id process_node $id
tg --token $root index --database
server stop $remote

# Keep the remote token but read the process locally with only node permission.
let reference = $process | str replace 'location=remote&' ''
let data = tg --token $reader.token process get --json --tokens $reference | from json
let children = tg --token $root process children --tokens $reference | from json
let outcome = tg --token $reader.token wait $reference | from json

# An inherited process token alone cannot prove access to the output directory.
for ref in [$data.output.node.value $children.0.process $outcome.output.value] {
	let resources = $ref | referent tokens remote | each {|token| $token | token body | get resource }
	assert (($ref | referent node) in $resources)
}

let bare = tg --token $root process get --json --tokens $id | from json
assert not ($bare.output.node.value | str contains 'tokens[remote]')
assert not ($bare.children.0.process | str contains 'tokens[remote]')
