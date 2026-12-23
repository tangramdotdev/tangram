use ../../util/test.nu *

# Checking in a single file produces the expected object and writes no lockfile.

let local = server spawn

let path = artifact {
	README.md: 'Hello, World!'
}

let id = tg checkin $path | str trim
let output = tg checkin --raw $path | from json
assert equal $output.artifact $id
assert equal $output.source { kind: path, path: ($path | path expand) }
tg index

let object = tg object get --blobs --depth=inf --pretty $id
snapshot --name object $object

let metadata = tg object metadata --pretty $id
snapshot --name metadata $metadata

let lockfile_path = $path | path join 'tangram.lock'
assert (not ($lockfile_path | path exists))
