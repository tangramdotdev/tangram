use ../../../util/test.nu *

# Follow the rest of the path after a symlink to a directory artifact or one of its subdirectories.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default async function () {
			let target = await tg.directory({ file: "value" });
			let directory = await tg.directory({
				direct: tg.symlink(target),
				nested: tg.symlink({ artifact: tg.directory({ target }), path: "target" }),
			});
			let direct = await directory.get("direct/file");
			let nested = await directory.get("nested/file");
			let missing = await directory.tryGet("nested/missing");
			return [direct instanceof tg.File, nested instanceof tg.File, missing === null];
		}
	'
}

let output = tg build $path
snapshot $output '[true,true,true]'
