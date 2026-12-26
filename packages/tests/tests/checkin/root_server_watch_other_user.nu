use ../../util/test.nu *

# A server that runs as root does not let another user check in a path through the checkin or the watch of a user who can read the path.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

let server = server spawn --root

# Create a directory that only the user can read, in a directory that every user can search, and let every user search the user's directories above it.
let directory = mktemp --directory
let user = ^id -u
mut ancestor = $directory | path dirname
while $ancestor != '/' {
	if (^stat -c '%u' $ancestor) == $user {
		^chmod o+x $ancestor
	}
	$ancestor = $ancestor | path dirname
}
let path = $directory | path join 'directory'
mkdir ($path | path join 'nested')
'hello' | save ($path | path join 'file')
^chmod 755 $directory
^chmod 700 $path

# Check in the directory as the user, which creates a watch. Send the requests directly, because the client canonicalizes the path first, which another user cannot do.
let socket = $server.directory | path join 'socket'
let body = { options: { lock: null, root: true }, path: $path } | to json --raw
let request = [curl --silent --show-error --unix-socket $socket --header 'Accept: text/event-stream' --header 'Content-Type: application/json' --data $body 'http://localhost/checkin']
let output = ^$request.0 ...($request | skip 1) | complete
success $output
assert ($output.stdout | str contains '"artifact"') 'the user should check in the directory'

# Another user cannot check in the directory.
let output = ^sudo -n -u nobody ...$request | complete
success $output 'the request should reach the server'
assert (not ($output.stdout | str contains '"artifact"')) 'another user should not check in the directory'
assert ($output.stdout | str contains 'Permission denied')

# Another user cannot canonicalize a watch path inside the unreadable directory.
let nested = $path | path join 'nested' | path join 'file'
let encoded = $nested | url encode --all
let watch_request = [curl --silent --show-error --unix-socket $socket $'http://localhost/watches?path=($encoded)']
let output = ^sudo -n -u nobody ...$watch_request | complete
success $output 'the watch request should reach the server'
assert ($output.stdout | str contains 'Permission denied')
