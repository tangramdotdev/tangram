use ../../util/test.nu *

# A process can check in the store path of a symlink target that a destructive check-in put in the store without an authorization search.

let server = server spawn --config {
	verification: {
		permissions: {
			final: false
			initial: false
		}
	}
	vfs: false
}

# Prepopulate the checkout for the same empty directory created below with the destructive check-in of a process's output, so that checkout reuses it. Give the process the host's programs, which a Linux sandbox does not have and a macOS sandbox does not execute otherwise.
let mounts = if $nu.os-info.name == 'linux' {
	[/usr /lib /lib64] | where { path exists } | each { |path| [--mount $'($path):($path),ro'] } | flatten
} else {
	[--mount '/bin:/bin,ro']
}
tg run --no-tokens --sandbox ...$mounts --executable /bin/sh -- -c 'mkdir "$TANGRAM_OUTPUT"' | referent node

let path = artifact {
	tangram.ts: '
		export default async function () {
			const directory = await tg.directory({});
			return tg.build`tg checkin --no-tokens "\${SYMLINK%/*}/${directory.id}"`.env({
				SYMLINK: tg.symlink({ artifact: directory }),
			});
		}
	'
}

let output = tg build $path | complete
success $output "the process should check in the store path of its symlink target"
