use ../../util/test.nu *

# Check out a file that depends on a cached remote output, then separately check out the output's unread lib directory.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let root_token = random chars

# Spawn a remote whose permission searches never succeed, and its runner.
let search = { ancestor: { max_edges: 0, max_nodes: 0 }, descendant: { max_edges: 0, max_nodes: 0 } }
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	verification: { permissions: { searches: { unnamed: { final: $search, initial: $search } } } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json

# Check in the store path and use it as a dependency of a new file, as the linker does.
let path = artifact {
	tangram.ts: '
		export const child = () => tg.directory({ lib: tg.directory({ "libfoo.so.1": tg.file("foo") }) });

		export async function root() {
			const output = tg.Directory.expect(await tg.build(child).cached(true));
			return tg.build`
				set -e
				reference=$(tg checkin "$OUTPUT")
				file=$(tg put "tg.file({ \\"contents\\": tg.blob(\\"bar\\"), \\"dependencies\\": { \\"\${reference%%\\?*}\\": { \\"node\\": $reference } } })")
				tg checkout "$file"
				tg checkout --dependencies=false --force "$file" --path "$PWD/checkout"
			`.env({ OUTPUT: output });
		}

		export async function subpath() {
			const output = tg.Directory.expect(await tg.build(child).cached(true));
			return tg.build`
				set -e
				reference=$(tg checkin "$OUTPUT/lib")
				tg checkout "$reference" --path "$PWD/checkout"
				read -r contents < "$PWD/checkout/libfoo.so.1" || :
				test "$contents" = foo
			`.env({ OUTPUT: output });
		}
	'
}

# Build the child publicly on the runner as alice.
let builder = server spawn --name builder --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
tg --url $builder.url build --remote --public --user $alice.user.id $'($path)#child' | ignore
tg --url $remote.url --token $root_token index

# Use a fresh server for each case so the first checkout cannot populate the second server's cache.
for export in [root subpath] {
	let local = server spawn --name $'local_($export)' --config {
		remotes: { entries: { default: { trusted: true, url: $remote.url } } },
		vfs: true,
	}
	let output = tg --url $local.url build $'($path)#($export)' | complete
	success $output $'the ($export) checkout should succeed without a permission search'
}
