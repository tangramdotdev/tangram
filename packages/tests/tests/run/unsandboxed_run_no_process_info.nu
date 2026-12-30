use ../../util/test.nu *

# Running with --no-sandbox writes only the process's stdout and emits no process-info noise on stderr.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default function () {
			console.log("hello");
		}
	',
}

let output = tg run -v --no-sandbox $path | complete
success $output
assert equal $output.stdout "hello\n"
assert ($output.stderr == "")
