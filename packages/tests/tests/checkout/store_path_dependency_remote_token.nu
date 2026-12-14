use ../../util/test.nu *

# A process can check out a new file that depends on the store path of a public cached remote output, when the remote authorizes the output only through the token that it returned with the cache hit.

if $nu.os-info.name != 'linux' {
	return
}

let root_token = random chars

# Spawn a remote whose permission searches never succeed, and its runner.
let search = { ancestor: { max_edges: 0, max_nodes: 0 }, descendant: { max_edges: 0, max_nodes: 0 } }
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	verification: { permissions: { final: $search, initial: $search } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { default: { token: $created.token.token, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.token },
}
let alice = tg --url $remote.url login --verbose --name alice | from json

# The default function passes the cached child's output to a process, which checks in its store path, makes a new file that depends on it, and checks the file out, as a linker does.
let path = artifact {
	tangram.ts: '
		export const child = () => tg.directory({ lib: tg.directory({ "libfoo.so.1": tg.file("foo") }) });

		export default async function () {
			const output = tg.Directory.expect(await tg.build(child).cached(true));
			return tg.build`
				reference=$(tg checkin "$OUTPUT")
				file=$(tg put "tg.file({ \\"contents\\": tg.blob(\\"bar\\"), \\"dependencies\\": { \\"\${reference%%\\?*}\\": { \\"node\\": $reference } } })")
				tg checkout "$file" && tg checkout --dependencies=false --force "$file" --path "$PWD/checkout"
			`.env({ OUTPUT: output });
		}
	'
}

# Build the child publicly on the runner as alice.
let builder = server spawn --name builder --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}
tg --url $builder.url build --remote --public --user $alice.user.id $'($path)#child' | ignore
tg --url $remote.url --token $root_token index

# Build on a fresh anonymous local server whose default remote is trusted and whose sandboxes read artifacts through the VFS.
let local = server spawn --name local --config {
	remotes: { default: { trusted: true, url: $remote.url } },
	vfs: true,
}
let output = tg --url $local.url build $path | complete
success $output 'the process should check out the file'
