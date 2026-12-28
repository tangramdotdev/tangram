use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A process must be able to read the output of a child whose outcome it receives from the remote, because the scheduler sent the child to a runner, when permission searches are disabled and the push of the child's output is still in progress.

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

# Give the runner one CPU so that one child borrows it and the other waits in the scheduler.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, id: $created.data.id, remote: "default", token: $created.token.string },
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
	verification: { permissions: { searches: false } },
	# Let the child start before every object of its source has arrived.
	vfs: true,
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		// Import the module as a file, so that the parent does not receive the source by itself.
		import make from "./make.tg.ts" with { type: "file" };
		export default async () => {
			const blocker = await tg.spawn`read line`.stdin("pipe").sandbox();
			const module = new tg.Module({ kind: "typescript", referent: { node: make, options: {} } });
			const child = await tg.spawn(tg.Command.moduleArg(module, "default", [])).sandbox().connection("run");
			const { data: { status } } = await tg.client.getProcess(child.id, {});

			// Free the capacity for the scheduled child.
			await blocker.stdin.close();
			await blocker.wait();
			const directory = tg.Directory.expect(await child.output());

			const created = await directory.get("created").then(tg.Directory.expect);
			// Open the child by ID through the sandbox store before the process reads it.
			await tg.run({
				executable: "/bin/sh",
				args: ["-ec", `IFS= read -r value < "$1/file"; test "$value" = hello`, "sh", `/opt/tangram/store/${created.id}`],
			});
			const file = await created.get("file").then(tg.File.expect);
			return { status, text: await file.text };
		};
	',
	make.tg.ts: '
		import source from "./source" with { type: "directory" };
		export default () => tg.directory({ "created/file": "hello\n", source });
	',
	source: { data: 'hello', pad: 'padding' },
}

# Hold the store of the padding, which keeps the source unproven, and hold every outcome push after the blocker's, so that the remote does not receive what the processes create until the build finishes.
let pad = tg --url $local.url put 'tg.blob("padding")' | referent node
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $pad }
let push = checkpoint watch runner.process.outcome.sync.started --url $runner.url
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
assert equal $output { status: queued, text: "hello\n" } 'the parent should read the output of the scheduled child'
