use ../../util/test.nu *

let local = server spawn
let path = artifact {
	tangram.ts: 'export default () => tg.file("#!/bin/sh\necho diagnostic >&2\nexit 2", { executable: true });'
}

# Pass through the program's diagnostic and exit without an extra message.
for output in [
	(tg run -b $path | complete)
	(tgx $path | complete)
	(tg run --sandbox -x /bin/sh -- -c 'echo diagnostic >&2; exit 2' | complete)
] {
	assert equal $output.exit_code 2
	assert equal $output.stdout ""
	assert equal $output.stderr "diagnostic\n"
}

# Check out a failed process's artifact when available.
let target = (mktemp -d) | path join result
let output = tg run $'--checkout=($target)' -x /bin/sh -- -c 'echo partial > "$TANGRAM_OUTPUT"; exit 9' | complete
assert equal $output.exit_code 9
assert equal $output.stderr ""
assert equal (open --raw $target) "partial\n"
