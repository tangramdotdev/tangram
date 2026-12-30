use ../../util/test.nu *

# Eagerly pushing a built file object to a remote makes the object and its metadata identical on the local and remote servers.

# Create a remote server.
let remote = server spawn --cloud --name remote

# Create a local server.
let local = server spawn --name local

# Add the remote to the local server.
let output = tg remote put default $remote.url | complete
success $output

let path = artifact {
	tangram.ts: '
		export default function () {
			return tg.file("Hello, World!")
		}
	'
}

# Build the module.
let id = tg build $path

# Push the object.
let output = tg --no-quiet push $id --eager | complete
success $output
assert equal $output.stdout ""
assert equal $output.stderr ""

# A quiet push is silent too.
let quiet = tg --quiet push $id --eager | complete
success $quiet
assert equal $quiet.stdout ""
assert equal $quiet.stderr ""

# Confirm the object is on the remote and the same.
let local_object = tg get $id --blobs --depth=inf --pretty
let remote_object = tg --url $remote.url get $id --blobs --depth=inf --pretty
assert equal $local_object $remote_object

# Index.
tg index
tg --url $remote.url index

# Get the metadata.
let local_metadata = tg object metadata $id --pretty
let remote_metadata = tg --url $remote.url object metadata $id --pretty

assert equal $local_metadata $remote_metadata
