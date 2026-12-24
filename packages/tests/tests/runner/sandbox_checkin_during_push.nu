use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A sandbox on a runner with the VFS checks in an imported file's store path before the push delivers the file's contents.
let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	sync: { get: { store: { lmdb: { object_concurrency: 4, object_max_batch: 1 } } } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
	vfs: true,
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let path = artifact {
	tangram.ts: '
		import data from "./data.txt" with { type: "file" };
		export default () => tg.build`tg checkin ${data} > ${tg.output}`;
	',
	data.txt: 'hello',
}
let file = tg --url $local.url checkin (artifact 'hello') | referent node

# Hold the file contents on the remote during the build.
let contents = tg --url $local.url put 'tg.blob("hello")' | referent node
let contents_watch = tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $contents } | to json --raw) | from json | get watch
job spawn { tg --url $local.url build --remote $path | complete | job send 0 }
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.get.store.object $contents_watch | complete) 'the push should reach the held contents'

# Check that the build finishes without waiting for the file contents.
let output = job recv --timeout 30sec
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $contents_watch
success $output 'the checkin should finish while the file contents are held'
let output = tg --url $local.url read ($output.stdout | str trim)
assert equal ($output | referent node) $file
