use ../../util/test.nu *

# A command in the current sandbox can read the artifacts presented at checkout without a permission search.

if $nu.os-info.name != 'linux' {
	return
}

let local = server spawn --busybox --config {
	verification: { permissions: { initial: false, final: false } },
	vfs: true,
}

let path = artifact {
	tangram.ts: '
		import busybox from "busybox";
		export default async function () {
			let widened = tg.directory({ "file.txt": tg.file("widened contents") });
			return await tg.run`cat ${widened}/file.txt`.env(tg.build(busybox));
		}
	',
}

let output = tg run --sandbox $path | str trim
assert ($output == 'widened contents') $'expected the widened artifact to be readable in the current sandbox, got: ($output)'
