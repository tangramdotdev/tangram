use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A child that its parent spawns directly on their runner must be able to get a directory and its files that the parent is still pulling to the runner, when permission searches are disabled and the remote does not know of the child yet.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	# Store objects independently so that holding the padding does not hold the directory.
	sync: { get: { store: { lmdb: { object_concurrency: 4, object_max_batch: 1 } } } },
	verification: { permissions: { initial: false, final: false } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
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
		export default async () => {
			const pull = await tg.spawn({ executable: "tg", args: ["pull", directory.id], stderr: "null", stdout: "null" });
			const host = tg.host.current;
			await tg.build({ args: ["-c", ":"], executable: "/bin/sh", host });
			const file = await directory.get("data").then(tg.File.expect);
			await tg.build({
				args: [
					"-c",
					`tg get "\${0##*/}" > /dev/null && tg get "$1" > /dev/null`,
					tg`${directory}`,
					file.id,
				],
				executable: "/bin/sh",
				host,
			}).sandbox(true);
			await pull.signal("TERM");
			return "done";
		};
	',
	directory: { data: 'hello', pad: 'padding' },
}

# Hold the store of a blob that no process reads, so that the push to the remote and the parent's pull are still in progress when the child runs.
let pad = tg --url $local.url put 'tg.blob("padding")' | referent node
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $pad }
let start = checkpoint watch runner.process.start --url $runner.url
let pull = checkpoint watch sync.get.store.object --url $runner.url
let build = job spawn {
	let job_id = job id
	let output = timeout 40s tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Wait for the runner to receive the parent's pull, and hold the connections that tell the remote of the children and their sandboxes.
checkpoint wait $start | ignore
let process = checkpoint watch runner.process.control.start.sent --url $runner.url
let sandbox = checkpoint watch runner.sandbox.control.connect --url $runner.url
let exit = checkpoint watch runner.process.exit --url $runner.url
checkpoint continue $start 0
checkpoint wait $start --after 0 | ignore
checkpoint wait $pull | ignore
checkpoint unwatch $pull
checkpoint unwatch $start

# Release the connections once the child that gets the directory exits.
checkpoint wait $exit | ignore
checkpoint continue $exit 0
checkpoint wait $exit --after 0 | ignore
checkpoint unwatch $process
checkpoint unwatch $sandbox
checkpoint unwatch $exit
let output = job recv --tag $build --timeout 50sec
checkpoint unwatch $store
success $output 'the child should get the directory and its file while the pull is in progress'
assert equal $output.stdout "\"done\"\n"
