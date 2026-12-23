use ../../util/test.nu *
use ../../util/checkin.nu checkin-output
use ../../util/vfs.nu

# Checkin resolves a VFS store subpath to its artifact and a store source.

vfs skip_unless_supported

let server_path = mktemp --directory
let local = server spawn --directory $server_path --config { vfs: true }
vfs assert_mounted $server_path
let directory = tg put 'tg.directory({ "bin": tg.directory({ "program": tg.file("contents") }) })' | referent node
let file = tg put 'tg.file("contents")' | referent node
for name in [$directory $'($directory).tg.ts'] {
	let path = vfs root $server_path $name | path join bin program
	let output = checkin-output $local $path
	assert equal $output.artifact $file
	assert equal $output.source { kind: store, id: $directory, path: 'bin/program' }
}

# A module suffix is a store alias for the same artifact.
let path = vfs root $server_path $'($file).tg.ts'
let output = checkin-output $local $path
assert equal $output.artifact $file
assert equal $output.source { kind: store, id: $file }
