use ../../util/test.nu *
use ../../util/vfs.nu

# The dependency xattr preserves the name of the dependency.

vfs skip_unless_supported

let server_path = mktemp --directory
let local = server spawn --name local --directory $server_path --config { vfs: true }
vfs assert_mounted $server_path

let module = artifact {
	tangram.ts: '
		export default async () => {
			const dependency = await tg.file("dependency");
			const file = await tg.file({
				contents: "input",
				dependencies: { dependency },
			});
			await file.store();
			return { dependency: dependency.id, file: file.id };
		}
	'
}
let artifacts = tg build $module | from json

let path = vfs root $server_path $artifacts.file
let dependencies = xattr_read 'user.tangram.dependencies' $path
assert equal ($dependencies | normalize) '["dependency"]'
