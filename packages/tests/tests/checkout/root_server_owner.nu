use ../../util/test.nu *

# A server that runs as root gives a file and a directory that it checks out into a user's directory to that user.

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

let tmp = mktemp --directory
let paths = [file directory] | each {|name|
	let id = tg checkin ($source | path join $name)
	let path = $tmp | path join $name
	tg checkout $id --path $path
	$path
}

let user = ^id -u | str trim
let owners = ^find ...$paths -exec stat -c '%u' '{}' ';' | lines | uniq
assert equal $owners [$user] 'the user should own everything that the server checked out'
