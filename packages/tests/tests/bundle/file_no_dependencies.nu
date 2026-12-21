use ../../util/test.nu *

# Bundling a checked-in file with no dependencies produces a bundled object that matches the snapshot.

let local = server spawn

let temp_file = mktemp --tmpdir
"hello!" | save --force $temp_file

# Check in the file.
let id = tg checkin $temp_file | referent node

# Bundle the file.
let bundle_id = tg bundle $id
assert equal $bundle_id $id
for flag in [--raw --json --table --print=tgon --pretty --compact --blobs --depth=1] {
	failure (tg bundle $flag $id | complete)
}

# Get the bundled object.
let output = tg object get $bundle_id --blobs --depth=inf --pretty
snapshot $output
