use ../../util/test.nu *

# The Python printer and the Rust parser preserve object IDs and template components.

let local = server spawn

let path = artifact {
	'test.tg.py': '
		async def default():
			file = await tg.file("hello")
			template = await tg.template("cat ", file)
			blob = await tg.blob(bytes([255]))
			directory = await tg.directory({"nested": {"file": file}, "empty": {}, "link": await tg.symlink({"artifact": file})})
			command = await tg.command({
				"args": [file, template, tg.Command.Value.string({"kind": "value", "value": 1})],
				"env": {"A": tg.Command.Value.value("typed")},
				"executable": "sh",
				"host": "x86_64-linux",
				"stdin": blob,
				"user": "alice",
			})
			for value in [template, blob, directory, command]:
				for indentation in [None, "  "]:
					text = tg.Value.print(value, {"indentation": indentation})
					assert tg.Value.stringify(tg.Value.parse(text)) == tg.Value.stringify(value), text
			return True
	'
}

let output = tg build ($path | path join test.tg.py)
snapshot $output 'true'
