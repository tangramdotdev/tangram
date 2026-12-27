use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A child that the scheduler sends to a runner must be able to read the objects of its command, both the objects that its parent created and the objects that its parent received, through the client and through the VFS, when permission searches are disabled and a push that supplies the objects is still in progress.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
	# Store objects independently so that holding the padding does not hold the other objects.
	sync: { get: { store: { lmdb: { object_concurrency: 4, object_max_batch: 1 } } } },
	verification: { permissions: { searches: false } },
}
let created = tg --url $remote.url --token $root_token runner create | from json

# Give the runner one CPU so that one child borrows it and the others wait in the scheduler.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, id: $created.data.id, remote: "default", token: $created.token.string },
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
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
			const blocker = await tg.spawn`read line`.stdin("pipe").sandbox();
			const directory = await tg.directory({ "created/file": "hello\n", source });
			const client = await tg.spawn(read, directory).sandbox().connection("run");
			const vfs = await tg.spawn({
				args: [
					"-c",
					tg`read created < ${directory}/created/file; read received < ${directory}/source/data; test "$created $received" = "hello world"`,
				],
				executable: "/bin/sh",
				host: tg.host.current,
			}).sandbox().connection("run");
			const statuses = [];
			for (const child of [client, vfs]) {
				const output = await tg.client.getProcess(child.id, {});
				statuses.push(output.data.status);
			}

			// Free the capacity for the scheduled children.
			await blocker.stdin.close();
			await blocker.wait();
			const outcomes = await Promise.all([client.wait(), vfs.wait()]);
			return { client: outcomes[0].output, exits: outcomes.map((outcome) => outcome.exit), statuses };
		};
		export const read = async (directory: tg.Directory) => {
			const created = await directory.get("created/file").then(tg.File.expect);
			const received = await directory.get("source/data").then(tg.File.expect);
			return await created.text + await received.text;
		};
	',
	source: { data: 'world', pad: 'padding' },
}

# Hold the store of the padding, which keeps the source unproven, and hold every command push after the blocker's, so that the remote does not receive what the processes create until the build finishes.
let pad = tg --url $local.url put 'tg.blob("padding")' | referent node
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $pad }
let push = checkpoint watch runner.process.command.sync.started --url $runner.url
let build = job spawn {
	let job_id = job id
	let output = timeout 40s tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}
let blocker = checkpoint wait $push
checkpoint continue $push $blocker.hit
checkpoint wait $push --after $blocker.hit | ignore
let output = job recv --tag $build --timeout 50sec
checkpoint unwatch $push
checkpoint unwatch $store
success $output 'the build should finish while the pushes are in progress'
let output = $output.stdout | from json
assert equal $output { client: "hello\nworld", exits: [0 0], statuses: [queued queued] } 'the scheduled children should read the objects of their commands'
