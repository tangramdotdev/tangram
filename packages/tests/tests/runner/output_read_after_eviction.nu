use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A process must be able to read what another process gave it, both an object that the other process created and an object that it received, after the server forgets the other process's cached permissions, when permission searches are disabled and the objects were given while their subtrees were not proven.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	# Store objects independently so that holding the padding does not hold the other objects.
	sync: { get: { store: { lmdb: { object_concurrency: 4, object_max_batch: 1 } } } },
	verification: { permissions: { searches: false } },
	vfs: true,
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		// Import the module as a file, so that this process does not receive the source by itself.
		import make from "./make.tg.ts" with { type: "file" };
		export default async () => {
			const module = new tg.Module({ kind: "typescript", referent: { node: make, options: {} } });
			const directory = tg.Directory.expect(await tg.build(tg.Command.moduleArg(module, "default", [])));
			return await tg.build({
				args: [
					"-c",
					tg`read created < ${directory}/created/file; read received < ${directory}/source/pad; test "$created $received" = "hello padding"`,
				],
				executable: "/bin/sh",
				host: tg.host.current,
			}).sandbox(true);
		};
	',
	make.tg.ts: '
		import source from "./source" with { type: "directory" };
		export default () => tg.directory({ "created/file": "hello\n", source });
	',
	source: { pad: 'padding' },
}

# Hold the store of the padding so that the source stays unproven, hold the background capture of permissions so that only the eviction can record them, and hold the start of every process.
let pad = tg --url $local.url put 'tg.blob("padding")' | referent node
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $pad }
let capture = checkpoint watch capture.started --url $remote.url --token $root_token
let start = checkpoint watch runner.process.start --url $remote.url --token $root_token
let build = job spawn {
	let job_id = job id
	let output = timeout 40s tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Hold the reader after it receives the directory, and let the push finish.
let root = checkpoint wait $start
checkpoint continue $start $root.hit
let make = checkpoint wait $start --after $root.hit
checkpoint continue $start $make.hit
checkpoint wait $start --after $make.hit | ignore
let evicted = checkpoint watch permission.evict.finished --url $remote.url --token $root_token --params { principal: $make.params.process }
checkpoint unwatch $store

# Release the reader once the server forgets the permissions of the process that made the directory.
checkpoint wait $evicted | ignore
checkpoint unwatch $evicted
checkpoint unwatch $start
let output = job recv --tag $build --timeout 50sec
checkpoint unwatch $capture
success $output 'the reader should read the files'
