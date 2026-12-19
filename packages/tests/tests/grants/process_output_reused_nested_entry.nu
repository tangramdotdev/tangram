use ../../util/test.nu *

# Reusing a deeply nested output in another directory preserves subtree access.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default async function () {
			let directory = await tg.build(createDirectory).then(tg.Directory.expect);
			let entries = await directory.entries;
			let child = entries["child"];
			return tg.directory({ wrap: tg.directory({ reused: child }) });
		}

		export function createDirectory() {
			let directory = tg.directory({ leaf: tg.file("hi") });
			for (let i = 0; i < 20; i++) {
				directory = tg.directory({ child: directory });
			}
			return directory;
		}
	',
}
let out = tg build $path | complete
success $out "reusing a deep directory entry nested in a new output should authorize as subtree"
