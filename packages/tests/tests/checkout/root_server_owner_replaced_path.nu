use ../../util/test.nu *

# A server that runs as root gives away only what it checked out, also if the user replaces the path of the checkout with a symbolic link to a directory of root while the server sets the owner.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

let server = server spawn --root --config { advanced: { checkpoints: true } }

let source = artifact {
	directory: {
		file: 'Hello, World!'
	}
}
let id = tg checkin ($source | path join 'directory')

# Create a directory of the user, and in it a directory of root with a file.
let own = mktemp --directory
let other = $own | path join 'other'
sudo -n install -d -m 755 $other
sudo -n touch ($other | path join 'file')

# Check out, and stop the server when it has opened the directory that it checked out to set the owner of its entries.
let path = $own | path join 'checkout'
let moved = $own | path join 'moved'
let watch = checkpoint watch checkout.owner.directory
let checkout = job spawn {
	let job_id = job id
	tg checkout $id --path $path | complete | job send --tag $job_id 0
}
let hit = checkpoint wait $watch

# Replace the path with a symbolic link to the directory of root, as the user can in a directory of their own.
mv $path $moved
ln -s $other $path
checkpoint continue $watch $hit.hit
checkpoint unwatch $watch
success (job recv --tag $checkout --timeout 10sec)

# Get the owners, and remove the directory of root, which the user cannot remove.
let user = ^id -u | str trim
let other_owners = ^find $other -exec stat -c '%u' '{}' ';' | lines | uniq
let moved_owners = ^find $moved -exec stat -c '%u' '{}' ';' | lines | uniq
sudo -n rm -rf $other

assert equal $other_owners ['0'] 'root should still own the directory that the server did not check out'
assert equal $moved_owners [$user] 'the user should own everything that the server checked out'
