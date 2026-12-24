use ../../../util/test.nu *

# The JavaScript printer and the Rust parser preserve object IDs and template components.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default async function () {
			let file = await tg.file("hello");
			let template = await tg.template("cat ", file);
			let blob = await tg.blob(new Uint8Array([255]));
			let directory = await tg.directory({ nested: { file }, empty: {}, link: tg.symlink({ artifact: file }) });
			let command = await tg.command({
				args: [file, template, tg.Command.Value.string({ kind: "value", value: 1 })],
				env: { A: tg.Command.Value.value("typed") },
				executable: "sh",
				host: tg.host.current,
				stdin: blob,
				user: "alice",
			});
			for (let value of [template, blob, directory, command]) {
				for (let indentation of [null, "  "]) {
					let text = tg.Value.print(value, { indentation });
					tg.assert(tg.Value.stringify(tg.Value.parse(text)) === tg.Value.stringify(value), text);
				}
			}
			return true;
		}
	'
}

let output = tg build $path
snapshot $output 'true'
