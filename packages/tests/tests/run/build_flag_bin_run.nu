use ../../util/test.nu *

# Both tgx and tg run -b use the built directory's bin/run unless an executable is specified.
let local = server spawn

let path = artifact {
	bin: (directory {
		run: (file --executable '
			#!/bin/sh
			echo "unexpected"
		')
	})
	tangram.ts: '
		export default function () {
			return tg.directory({
				"bin/rg": tg.file("#!/bin/sh\necho \"$#:$1\"", { executable: true }),
				"bin/run": tg.symlink("rg"),
				"bin/other": tg.file("#!/bin/sh\necho other", { executable: true }),
			});
		}
	'
}

let output = tgx $path "two words" | complete
success $output
assert equal $output.stdout "1:two words\n"

for args in [[$path -v] [$path -- -v] [-v $path -v]] {
	let output = tgx ...$args | complete
	success $output
	assert equal $output.stdout "1:-v\n"
}

let output = tg run -b $path "two words" | complete
success $output
assert equal $output.stdout "1:two words\n"

let output = tgx -x bin/other $path | complete
success $output
assert equal $output.stdout "other\n"
