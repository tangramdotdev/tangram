use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A process whose command references an artifact that the server does not have fails with an error before it runs, with and without the VFS, and runs once the artifact is stored again.
let module = artifact {
	tangram.ts: '
		export default (id: tg.File.Id) => tg.command({
			args: ["-c", "IFS= read -r value < \"$1\" && test \"$value\" = hello", "sh", tg`${tg.File.withId(id)}`],
			executable: "/bin/sh",
			host: tg.host.current,
		});
	',
}
for vfs in [false true] {
	let local = server spawn --config { vfs: $vfs }

	# Store the file, and remove it with a clean.
	let file = tg put --no-tokens 'tg.file("hello\n")' | referent node
	tg clean
	failure (tg object get $file | complete) 'the clean should remove the file'

	# Create a command that references the file.
	let command = tg build $module --arg-string $file

	# Building the command fails with an error that names the file.
	let output = tg build --sandbox $command | complete
	failure $output $'the build should fail with vfs ($vfs)'
	assert ($output.stderr | str contains 'failed to ensure artifact availability') $'the build should fail before it runs with vfs ($vfs), got: ($output.stderr)'
	assert ($output.stderr | str contains $file) $'the error should name the file with vfs ($vfs), got: ($output.stderr)'

	# Index the failed build, so that a build of the same command could reuse it, and store the file again.
	tg index
	tg put --no-tokens 'tg.file("hello\n")' | ignore

	# Building the command again runs it instead of reusing the failure.
	let output = tg build --sandbox $command | complete
	success $output $'the build should succeed once the file is stored with vfs ($vfs)'

	server stop $local
}
