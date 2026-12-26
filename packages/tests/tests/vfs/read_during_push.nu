use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A sandboxed process must be able to read files through the VFS as soon as they arrive, while the rest of their directory is still being pushed, when permission searches are disabled.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	# Store objects independently so that holding the padding does not hold the other objects.
	sync: { get: { store: { lmdb: { object_concurrency: 4, object_max_batch: 1 } } } },
	verification: { permissions: { initial: false, final: false } },
	vfs: true,
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		import directory from "./directory" with { type: "directory" };
		export default () => tg.build({
			args: ["-c", tg`{ read -r line; echo "$line"; } < ${directory}/nested/data > ${tg.output}; { read -r line; echo "$line"; } < ${directory}/cycle/a.tg.ts >> ${tg.output}`],
			executable: "/bin/sh",
			host: tg.host.current,
		}).sandbox(true).then(tg.File.expect).then((file) => file.text());
	',
	directory: {
		# Import the modules from each other so that their files are nodes of a graph.
		cycle: { a.tg.ts: "import \"./b.tg.ts\";\n", b.tg.ts: "import \"./a.tg.ts\";\n" },
		nested: { data: "hello\n" },
		pad: 'padding',
	},
}

# Hold the store of a blob that the process does not read, so that the push is still in progress when the process reads the files.
let pad = tg --url $local.url put 'tg.blob("padding")' | referent node
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $pad }
let output = timeout 20s tg --url $local.url build --remote $path | complete
checkpoint unwatch $store
success $output 'the process should read the files while the push is in progress'
assert equal $output.stdout ('"hello\nimport \"./b.tg.ts\";\n"' + "\n")
