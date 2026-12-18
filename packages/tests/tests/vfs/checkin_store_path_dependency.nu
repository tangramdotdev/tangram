use ../../util/test.nu *

# A process checks in a symlink target it has read through the VFS without a permission search.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let transports = if (fuse_io_uring_available) { [read_write io_uring] } else { [read_write] }
for io in $transports {
	let local = server spawn --name local --busybox --config {
		verification: {
			permissions: {
				final: false
				initial: false
			}
		}
		vfs: { io: $io, kind: fuse, passthrough: disabled }
	}

	let path = artifact {
		tangram.ts: r#'
			import busybox from "busybox";

			export default async function () {
				const file = await tg.file("hello\n");
				const link = await tg.symlink({ artifact: file });
				return tg.build`
					target=$(readlink -f ${link}) || exit 1
					cat "$target" || exit 1
					tg checkin "$target" > ${tg.output}
				`.env(tg.build(busybox));
			}
		'#,
	}

	let output = tg build $path | complete
	success $output $'the process should check in the symlink target it read over ($io) with permission searches disabled'
	let reference = tg read ($output.stdout | str trim) | str trim
	assert equal (tg read $reference | str trim) 'hello'
	server stop $local
}
