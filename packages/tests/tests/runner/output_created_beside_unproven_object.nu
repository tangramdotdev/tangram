use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A process must be able to read what another process on its runner created, both through the client and through the VFS, when the creator put it in a directory beside an object whose subtree is not proven, permission searches are disabled, and the remote has not received the directory.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	# Store objects independently so that holding the padding does not hold the other objects.
	sync: { get: { store: { lmdb: { object_concurrency: 4, object_max_batch: 1 } } } },
	verification: { permissions: { searches: false } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
	verification: { permissions: { searches: false } },
	vfs: true,
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		import source from "./source" with { type: "directory" };
		export default async () => {
			const directory = await tg.build(make);
			const client = tg.build(read, directory).then(() => true, () => false);
			const host = tg.host.current;
			const vfs = tg.build({
				args: ["-c", tg`read contents < ${directory}/created/file && test "$contents" = "hello"`],
				executable: "/bin/sh",
				host,
			}).sandbox(true).then(() => true, () => false);
			return { client: await client, vfs: await vfs };
		};
		export const make = () => tg.directory({ "created/file": "hello\n", source });
		export const read = async (directory: tg.Directory) => {
			const file = await directory.get("created/file").then(tg.File.expect);
			return await file.text;
		};
	',
	source: { pad: 'padding' },
}

# Hold the store of the padding so that the source stays unproven, and hold the outcome pushes so that the remote does not receive what the processes create.
let pad = tg --url $local.url put 'tg.blob("padding")' | referent node
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $pad }
let outcome = checkpoint watch runner.process.outcome.sync.started --url $runner.url
let exit = checkpoint watch runner.process.exit --url $runner.url
let build = job spawn {
	let job_id = job id
	let output = timeout 40s tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Release the pushes once every process has exited.
mut hit = checkpoint wait $exit
for _ in 1..3 {
	checkpoint continue $exit $hit.hit
	$hit = checkpoint wait $exit --after $hit.hit --timeout 10sec
}
checkpoint unwatch $exit
checkpoint unwatch $outcome
checkpoint unwatch $store
let output = job recv --tag $build --timeout 50sec
success $output 'the build should finish'
let output = $output.stdout | from json
assert $output.client 'the client should read the created file'
assert $output.vfs 'the VFS should read the created file'
