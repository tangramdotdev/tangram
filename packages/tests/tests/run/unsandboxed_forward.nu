use ../../util/test.nu *

let local = server spawn

# Send signals only to tg run and have its child acknowledge each delivery before sending the next.
let script = r#'
	#!/bin/sh
	trap 'echo received; kill -TERM "$PPID"' USR1
	trap 'exit 17' TERM
	kill -USR1 "$PPID"
	while :; do :; done
'#
let executable = artifact (file --executable $script)
let path = artifact {
	tangram.ts: 'export default (script) => tg.file(script, { executable: true });'
}
for output in [
	(tg run $executable | complete)
	(tg --quiet run -b --build-arg-string ($script | str trim) $path | complete)
] {
	assert equal $output.exit_code 17
	assert equal $output.stdout "received\n"
	assert equal $output.stderr ""
}
