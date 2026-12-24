use ../../util/test.nu *

# Print simple files, directory entries, and symlink paths in their compact forms.

let local = server spawn

let path = artifact {
	'test.tg.py': '
		async def default():
			file = await tg.file("hello")
			directory = await tg.directory({"a": file, "b": await tg.symlink("../a")})
			return tg.Value.print(directory)
	'
}
let output = tg build ($path | path join test.tg.py)
snapshot $output '"tg.directory({\"a\":\"hello\",\"b\":tg.symlink(\"../a\")})"'
