use ../../util/test.nu *

# Importing a file that the default ignore patterns exclude, such as a lockfile or a .DS_Store, fails, in a module that is its own root and in a package.

let local = server spawn

for name in ['.DS_Store' 'tangram.lock' 'main.tg.ts.lock' 'main.tgi.ts.lock'] {
	let import = $'import "./($name)" with { type: "file" };'

	# Import the file from a module that is its own root.
	let path = artifact {
		main.tg.ts: $import
		$name: 'a'
	}
	let output = tg checkin --no-tokens --no-lock ($path | path join main.tg.ts) | complete
	failure $output $'the checkin of a module that imports ($name) should fail'
	assert ($output.stderr | str contains 'cannot depend on an ignored path')

	# Import the file from a package.
	let path = artifact {
		tangram.ts: $import
		$name: 'a'
	}
	let output = tg checkin --no-tokens --no-lock $path | complete
	failure $output $'the checkin of a package that imports ($name) should fail'
	assert ($output.stderr | str contains 'cannot depend on an ignored path')
}
