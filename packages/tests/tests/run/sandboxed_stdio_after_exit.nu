use ../../util/test.nu *

# Wait for a process with full pipes before reading either stream.
let local = server spawn --config { runner: { stdio: { buffer_size: 1 } } }
let path = artifact {
	tangram.ts: '
		export default async () => {
			const process = await tg.spawn`printf stdout; printf stderr >&2`
				.stdout("pipe")
				.stderr("pipe")
				.sandbox();
			const outcome = await process.wait();
			return {
				exit: outcome.exit,
				stdout: await process.stdout.readAllToString(),
				stderr: await process.stderr.readAllToString(),
			};
		};
	'
}
let output = timeout 30s tg run $path | from json
assert equal $output { exit: 0, stdout: stdout, stderr: stderr }
