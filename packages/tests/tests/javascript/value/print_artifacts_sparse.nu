use ../../../util/test.nu *

# Print simple files, directory entries, and symlink paths in their compact forms.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default async function () {
			let filePrint = tg.Value.print(await tg.file("hello"));
			let pathSymlink = tg.Value.print(await tg.symlink("a/b"));
			let target = await tg.file("target");
			let artifactSymlink = tg.Value.print(await tg.symlink({ artifact: target }));
			return (
				filePrint === `tg.file("hello")` &&
				pathSymlink === `tg.symlink("a/b")` &&
				artifactSymlink === `tg.symlink(tg.file("target"))` &&
				tg.Value.print(await tg.directory({a: target})) === `tg.directory({"a":"target"})`
			);
		}
	'
}

let output = tg build $path
snapshot $output 'true'
