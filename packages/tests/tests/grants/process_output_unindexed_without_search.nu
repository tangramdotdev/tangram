use ../../util/test.nu *

# A process must be able to pass the output of one child to another without a permission search when it waits for the first child after that child has finished and before the index has recorded what that child wrote.
let local = server spawn --config {
	advanced: { checkpoints: true },
	runner: { process_state_ttl: 0 },
	verification: { permissions: { initial: false, final: false } },
	vfs: false,
}
let path = artifact {
	tangram.ts: '
		export default async () => {
			const process = await tg.spawn(source).sandbox();
			await tg.build(gate);
			const directory = await process.output();
			return await tg.build(read, directory);
		};

		export const source = () => {
			return tg.directory({ file: tg.file("contents") });
		};

		export const gate = () => {
			return null;
		};

		export const read = async (directory: tg.Directory) => {
			const file = await directory.get("file").then(tg.File.expect);
			return await file.text;
		};
	',
}

# Hold the start of every process and the end of the source's control.
let start = checkpoint watch runner.process.start
let linger = checkpoint watch runner.process.control.linger.finished
let process = tg build --detach $path | referent node

# Let the parent start, and hold the index once it has recorded the source, before the source starts.
checkpoint pass $start | ignore
let source = checkpoint wait $start --after 0
tg index
let write = checkpoint watch index.write
checkpoint continue $start $source.hit

# Hold the gate until the source has finished and its control has ended, while the runner still holds the source's state and the index records nothing that the source wrote.
checkpoint wait $start --after $source.hit | ignore
checkpoint wait $linger | ignore

# Release the gate so that the parent waits for the source, and release the index once a verification waits for it or the build finishes.
let verification = checkpoint watch verification.index.wait
checkpoint unwatch $start
job spawn {
	tg wait $process | complete | job send --tag 1 0
}
job spawn {
	try { checkpoint wait $verification | ignore }
	null | job send --tag 1 0
}
let message = job recv --tag 1 --timeout 30sec
checkpoint unwatch $write
checkpoint unwatch $verification
checkpoint unwatch $linger
let output = if $message == null { job recv --tag 1 --timeout 30sec } else { $message }
success $output 'the wait should succeed'
let outcome = $output.stdout | from json
assert equal $outcome.exit 0 'the build should succeed without a permission search'
assert equal $outcome.output 'contents'
