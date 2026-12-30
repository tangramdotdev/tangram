use ../../util/test.nu *

# A standalone Python module reports an exception even without a Tangram parent.
let local = server spawn
let path = artifact {
	tangram.py: '
		def default():
		    raise ValueError("python exec failed")
	'
}
let output = tg exec $path | complete
assert equal $output.exit_code 1
assert ($output.stderr | str contains "python exec failed") $output.stderr

# A standalone Python module can exec another command without an output path.
let path = artifact {
	tangram.py: '
		async def default():
		    await tg.exec({"executable": "/bin/sh", "args": ["-c", "echo replaced"]})
	'
}
let output = tg exec $path | complete
success $output
assert equal $output.stdout "replaced\n"
