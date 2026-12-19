use ../../util/test.nu *

# Checking in the target of a graph symlink stores a readable pointer object.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let local = server spawn --busybox --config { vfs: { kind: fuse, passthrough: disabled } }
let path = artifact {
	tangram.ts: '
		import busybox from "busybox";

		export default async function () {
			const graph = await tg.graph({ nodes: [
				{ kind: "symlink", artifact: 1 },
				{ kind: "directory", entries: {} },
			] });
			const link = await tg.symlink({ graph, index: 0, kind: "symlink" });
			return tg.build`
				target=$(readlink -f ${link}) || exit 1
				test -d "$target" || exit 1
				tg checkin "$target" > ${tg.output}
			`.env(tg.build(busybox));
		}
	'
}
let output = tg build $path | referent node
let id = tg read $output | referent node
tg object get $id | ignore
