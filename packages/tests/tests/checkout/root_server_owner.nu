use ../../util/test.nu *

# A server that runs as root gives a file and a directory that it checks out to the user who asked for them, also in a directory that the user can write to but does not own.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

let server = server spawn --root

let source = artifact {
	file: 'Hello, World!'
	directory: {
		file: 'Hello, World!'
		link: (symlink 'file')
	}
}

# Create a directory of the user, and in it a directory of root that every user can write to.
let own = mktemp --directory
let shared = $own | path join 'shared'
sudo -n install -d -m 1777 $shared

let paths = [$own $shared] | each {|directory|
	[file directory] | each {|name|
		let id = tg checkin ($source | path join $name)
		let path = $directory | path join $name
		tg checkout $id --path $path
		$path
	}
} | flatten

let user = ^id -u | str trim
let owners = ^find ...$paths -exec stat -c '%u' '{}' ';' | lines | uniq
assert equal $owners [$user] 'the user should own everything that the server checked out'
