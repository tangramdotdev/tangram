use ../../util/test.nu *

# A server that runs as root refuses to mount a directory that the caller cannot read, and a server refuses a mount from a caller that is not connected to its unix socket.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

# Create a directory that only the user can read, in a directory that every user can search, and let every user search the user's directories above it.
let directory = mktemp --directory
let user = ^id -u | str trim
mut ancestor = $directory | path dirname
while $ancestor != '/' {
	if (^stat -c '%u' $ancestor | str trim) == $user {
		^chmod o+x $ancestor
	}
	$ancestor = $ancestor | path dirname
}
let path = $directory | path join 'directory'
mkdir $path
'secret' | save ($path | path join 'file')
^chmod 755 $directory
^chmod 700 $path

# The user can create a sandbox that mounts the directory.
let server = server spawn --root
let socket = $server.directory | path join 'socket'
let host = $'(uname | get machine)-linux'
let body = { host: $host, mounts: [$'($path):/mnt,ro'] } | to json --raw
let request = [curl --silent --show-error --unix-socket $socket --header 'Content-Type: application/json' --data $body 'http://localhost/sandboxes']
let output = ^$request.0 ...($request | skip 1) | complete
success $output
assert ($output.stdout | str contains '"sbx_') $'the user should create the sandbox: ($output.stdout)'
let sandbox = $output.stdout | from json | get data.id
tg --url $server.url sandbox status --until started $sandbox
tg --url $server.url sandbox stop $sandbox
tg --url $server.url sandbox status --until stopped $sandbox

# Another user cannot start the stopped sandbox that mounts the directory.
let start_request = [curl --silent --show-error --unix-socket $socket --request POST --header 'Content-Type: application/json' --data '{}' $'http://localhost/sandboxes/($sandbox)/start']
let output = ^sudo -n -u nobody ...$start_request | complete
success $output 'the start request should reach the server'
assert ($output.stdout | str contains 'Permission denied') $'another user should not start a sandbox with an unreadable mount: ($output.stdout)'

# The user can still start the stopped sandbox.
tg --url $server.url sandbox start --wait $sandbox
tg --url $server.url sandbox destroy $sandbox

# Another user cannot create a sandbox that mounts the directory.
let output = ^sudo -n -u nobody ...$request | complete
success $output 'the request should reach the server'
assert (not ($output.stdout | str contains '"sbx_')) $'another user should not mount the directory: ($output.stdout)'
assert ($output.stdout | str contains 'Permission denied')
server stop $server

# A server without a local runner refuses host mounts.
let api = server spawn --name api --config {
	roles: [api indexer scheduler],
}
let output = tg --url $api.url sandbox create --no-tokens --mount $'($directory):/mnt,ro' | complete
failure $output 'a server without a local runner should refuse host mounts'
assert ($output.stderr | str contains 'a server without a local runner cannot mount host paths')
server stop $api

# A caller that is not connected to the server's unix socket cannot mount a path, and can create a sandbox without one.
let root_token = random chars
let url = $'http://127.0.0.1:(port)'
let server = server spawn --url $url --config { authentication: { root: { token: $root_token } } }
let output = tg --url $url --token $root_token sandbox create --no-tokens --mount $'($directory):/mnt,ro' | complete
failure $output 'the mount should be refused'
assert ($output.stderr | str contains "cannot name paths")
let output = tg --url $url --token $root_token run --no-tokens --sandbox --mount $'($directory):/mnt,ro' --executable /bin/true | complete
failure $output 'the mount of a process sandbox should be refused'
assert ($output.stderr | str contains "cannot name paths")
let output = tg --url $url --token $root_token sandbox create --no-tokens | complete
success $output 'the sandbox without a mount should be created'
server stop $server
