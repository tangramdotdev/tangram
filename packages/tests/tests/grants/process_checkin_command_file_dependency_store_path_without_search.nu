use ../../util/test.nu *

# A process must be able to check in a store path inside a dependency of a file in its command without a permission search.
let local = server spawn --config {
	verification: { permissions: { initial: false, final: false } },
	vfs: false,
}
let path = artifact {
	tangram.ts: '
		export default async (file: tg.File) => {
			const [dependency] = await file.dependencyObjects;
			const output = await tg.build`tg checkin "\${FILE%/*}/${dependency.id}/entry" > ${tg.output}`
				.env({ FILE: file })
				.then(tg.File.expect);
			return await output.text.then((text) => text.trim().split("?").at(0));
		};
	',
}
let entry = tg put 'tg.file("contents")' | referent node
let dependency = tg put (['tg.directory({"entry":' $entry '})'] | str join) | referent node
let file = tg put (['tg.file({"contents":"","dependencies":{"' $dependency '":{"node":' $dependency '}}})'] | str join) | referent node

let output = tg build $path -A $file | complete
success $output 'the process should check in the store path without a permission search'
assert equal ($output.stdout | from json) $entry
