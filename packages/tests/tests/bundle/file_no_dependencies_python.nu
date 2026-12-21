use ../../util/test.nu *

# Bundling a file with no dependencies in Python preserves the file.

let local = server spawn
let path = artifact {
	data: "hello"
	'test.tg.py': '
		async def default():
			return await tg.bundle(await tg.file("hello"))
	'
}
let expected = tg checkin ($path | path join data) | referent node
let actual = tg build ($path | path join test.tg.py) | referent node
assert equal $actual $expected
