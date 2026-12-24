use ../../util/test.nu *

# The --executable flag selects the executable to invoke across the run, exec, process exec, build, and spawn commands, including overriding the executable of a directory or builder artifact.

let local = server spawn

let path = artifact {
	hello: (file --executable '
		#!/bin/sh
		echo "hello $1"
	')
	goodbye: (file --executable '
		#!/bin/sh
		echo "goodbye $1"
	')
}
let directory = tg checkin $path | referent node
let executable = tg checkin ($path | path join "hello") | referent node
let replacement = tg checkin ($path | path join "goodbye") | referent node

let output = tg run --executable $executable --arg-string run | complete
success $output
assert equal $output.stdout "hello run\n"

let output = tg run --executable /bin/sh -- -c "echo trailing" | complete
success $output
assert equal $output.stdout "trailing\n"

let output = tg exec --executable $executable --arg-string exec | complete
success $output
assert equal $output.stdout "hello exec\n"

let output = tg process exec --executable $executable --arg-string process-exec | complete
success $output
assert equal $output.stdout "hello process-exec\n"

let output = tg build --executable $executable --arg-string build | complete
success $output

let output = tg run --executable hello --arg-string joined $directory | complete
success $output
assert equal $output.stdout "hello joined\n"

let builder = artifact {
	tangram.ts: '
		export default function () {
			const script = tg.file("#!/bin/sh\necho \"built $1\"", { executable: true });
			return tg.directory({ hello: script });
		}
	'
}

let output = tg run --build --executable hello --arg-string joined $builder | complete
success $output
assert equal $output.stdout "built joined\n"

let output = tg run --build --executable $replacement --arg-string replaced-build $builder | complete
success $output
assert equal $output.stdout "goodbye replaced-build\n"

let output = tg run --executable $replacement --arg-string replaced ($path | path join "hello") | complete
success $output
assert equal $output.stdout "goodbye replaced\n"

let process = tg spawn --executable $executable --arg-string spawn | referent node
let output = tg wait $process | from json
assert ($output.exit == 0)
