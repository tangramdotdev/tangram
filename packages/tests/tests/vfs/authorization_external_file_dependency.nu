use ../../util/test.nu *

# An executable copied out of the store can open its declared dependency without a permission search.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let local = server spawn --config {
	verification: { permissions: { initial: false, final: false } }
	vfs: { kind: fuse }
}
let module = artifact {
	tangram.ts: '
		export default async function () {
			const directory = await tg.directory({ value: tg.file("dependency\n") });
			const executable = await tg.file({
				contents: `#!/bin/sh
					set -e
					IFS= read -r value < "/opt/tangram/store/${directory.id}/value"
					echo "$value"
				`,
				dependencies: { [directory.id]: directory },
				executable: true,
			});
			return tg.command({
				args: ["-ec", `
					tg checkout --dependencies=false --path /tmp/program "${executable.id}" >/dev/null
					/tmp/program
				`],
				env: { PROGRAM: executable },
				executable: "/bin/sh",
				host: tg.host.current,
			});
		}
	'
}
let command = tg build $module
let output = tg run --sandbox $command | complete
success $output 'the copied executable should be able to open its dependency'
assert equal $output.stdout "dependency\n"
