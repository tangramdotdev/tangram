use ../../util/test.nu *

let local = server spawn

# A plain nonzero exit is silent even if the process logged a diagnostic or checkout was requested.
for flags in [[] [--checkout]] {
	let output = tg build --view none ...$flags -x /bin/sh -- -c 'echo diagnostic >&2; exit 8' | complete
	assert equal $output.exit_code 8
	assert equal $output.stdout ""
	assert equal $output.stderr ""
}

# A failed build stops before the run, even when it produced an object.
let path = artifact (file --executable '#!/bin/sh
	echo partial > "$TANGRAM_OUTPUT"
	exit 6
')
let output = tg run -b $path | complete
assert equal $output.exit_code 6
assert ($output.stdout | str starts-with 'fil_')
assert equal $output.stderr ""
