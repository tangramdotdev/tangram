use ../../util/test.nu *

# A process can check out a new file whose dependency is a public cached remote output, even when the remote's permission search for a shared object in that output exhausts.
let root_token = random chars

# Spawn the remote with small permission search limits, and the runner.
let remote = server spawn --cloud --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	verification: { permissions: {
		final: { ancestor: { max_edges: 4, max_nodes: 4 } },
		initial: { ancestor: { max_edges: 4, max_nodes: 4 } },
	} },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { default: { token: $created.token.token, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.token },
}
let alice = tg --url $remote.url login --verbose --name alice | from json

# The child's lib directory holds a symlink that 64 other directories also hold. The default function makes a new file that depends on lib through a reference without a remote token, as a linker does, and checks it out from a sandbox.
let path = artifact {
	tangram.ts: '
		export const child = () => {
			const symlink = tg.symlink("libfoo.so.1");
			const other = {};
			for (let i = 0; i < 64; i++) {
				other[`sub${i}`] = tg.directory({ id: tg.file(`${i}`), "libfoo.so": symlink });
			}
			return tg.directory({
				lib: tg.directory({ "libfoo.so.1": tg.file("foo"), "libfoo.so": symlink }),
				other: tg.directory(other),
			});
		};

		export default async function () {
			const directory = tg.Directory.expect(await tg.build(child).cached(true));
			const lib = await directory.get("lib").then(tg.Directory.expect);
			await lib.load();
			const dependency = tg.Directory.withId(lib.id);
			const file = await tg.file({ contents: "bar", dependencies: { [lib.id]: dependency } });
			return tg.build`tg checkout "$FILE" && tg checkout --dependencies=false --force "$FILE" --path "$PWD/checkout"`.env({
				FILE: file.id,
				INPUT: file,
			});
		}
	'
}

# Build the child publicly on the runner as alice.
let builder = server spawn --name builder --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}
tg --url $builder.url build --remote --public --user $alice.user.id $'($path)#child' | ignore
tg --url $remote.url --token $root_token index
let lib = tg --url $builder.url put --no-tokens 'tg.directory({ "libfoo.so.1": tg.file("foo"), "libfoo.so": tg.symlink({ "path": "libfoo.so.1" }) })' | referent node
let symlink = tg --url $builder.url put --no-tokens 'tg.symlink({ "path": "libfoo.so.1" })' | referent node

# Hold the remote's permission search for lib, so that the local server reads lib locally and requests its children while the remote is still searching.
let local = server spawn --name local --config {
	remotes: { default: { trusted: true, url: $remote.url } },
}
let search = checkpoint watch verification.index --params { resource: $lib } --token $root_token --url $remote.url
let defer = checkpoint watch sync.put.queue.defer --params { id: $symlink } --token $root_token --url $remote.url
let job = job spawn {
	let job_id = job id
	let output = tg --url $local.url build $path | complete
	$output | job send --tag $job_id 0
}
checkpoint wait $search | ignore

# Release the search for lib once the remote has deferred the shared symlink, whose own search exhausted.
checkpoint pass $defer | ignore
checkpoint unwatch $search

# Build and check out the file on a fresh anonymous local server.
let output = job recv --tag $job --timeout 60sec
checkpoint unwatch $defer
success $output 'the process should check out the file'
