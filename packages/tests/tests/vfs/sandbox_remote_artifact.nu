use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A process whose command references an artifact that only the default remote stores runs and reads it, with and without the VFS, and a process whose command references an artifact that neither stores fails with an error before it runs.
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
	let remote = server spawn --name $'remote_($vfs)'
	let local = server spawn --name $'local_($vfs)' --config { remotes: { default: { url: $remote.url } }, vfs: $vfs }

	# Store a file and push it to the remote, store another file only locally, and remove both from the local server with a clean.
	let pushed = tg put --no-tokens 'tg.file("hello\n")' | referent node
	tg push $pushed
	let missing = tg put --no-tokens 'tg.file("missing\n")' | referent node
	tg clean
	failure (tg object get --local $pushed | complete) 'the clean should remove the pushed file'
	failure (tg object get --local $missing | complete) 'the clean should remove the missing file'

	# Building a command that references the file that only the remote stores reads it.
	let command = tg build $module --arg-string $pushed
	let output = tg build --sandbox $command | complete
	success $output $'the build should read the file from the remote with vfs ($vfs)'

	# Building a command that references the file that neither server stores fails with an error that names the file.
	let command = tg build $module --arg-string $missing
	let output = tg build --sandbox $command | complete
	failure $output $'the build should fail with vfs ($vfs)'
	assert ($output.stderr | str contains 'failed to ensure the artifacts are available') $'the build should fail before it runs with vfs ($vfs), got: ($output.stderr)'
	assert ($output.stderr | str contains $missing) $'the error should name the file with vfs ($vfs), got: ($output.stderr)'

	server stop $local
	server stop $remote
}
