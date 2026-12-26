use ../../util/test.nu *

# A process in a sandbox cannot check in or check out a path outside its sandbox by naming a traversal or a symlink that leads outside it, under every Linux backend.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}
if (which curl | is-empty) {
	skip_test 'this test requires curl'
}
let backends = [
	{ kind: builtin }
	...(if (which bwrap | is-empty) { [] } else { [{ kind: bubblewrap, path: (which bwrap | first | get path) }] })
	...(if (which runsc | is-empty) { [] } else { [{ kind: gvisor, path: (which runsc | first | get path), platform: systrap }] })
]
let mounts = [/usr /lib /lib64 /bin] | where { path exists } | each {|path| [--mount $'($path | path expand):($path),ro'] } | flatten
for backend in $backends {
	let local = server spawn --config { runner: { backend: $backend } }

	# Create a secret file and an empty target directory on the host, outside the sandbox.
	let directory = mktemp --directory
	let secret = $directory | path join 'secret'
	mkdir $secret
	'secret' | save ($secret | path join 'file')
	let target = $directory | path join 'target'
	mkdir $target
	let traversal = '/tmp' | path join ...(1..32 | each { '..' })

	# Send the requests directly from the sandbox, so that no client canonicalizes the paths first.
	let request = 'curl --silent --show-error --unix-socket /opt/tangram/socket --header "Authorization: Bearer $TANGRAM_TOKEN" --header "Accept: text/event-stream" --header "Content-Type: application/json"'
	let checkin = {|path| $"($request) --data '({ options: { lock: null }, path: $path } | to json --raw)' http://localhost/checkin" }
	let checkout = {|path| $request + ' --data "{\"nodes\":[\"$artifact\"],\"path\":\"' + $path + '\"}" http://localhost/checkout' }
	let secret_traversal = $traversal | path join ($secret | str trim --left --char '/') file
	let target_traversal = $traversal | path join ($target | str trim --left --char '/') traversal
	let script = [
		'set -e'
		$'ln -s ($secret) /tmp/secret'
		$'ln -s ($target) /tmp/target'
		'mkdir /tmp/data'
		'echo data > /tmp/data/file'
		('response=$(' + (do $checkin /tmp/data/file) + ')')
		"artifact=$(echo \"$response\" | grep -o 'fil_[0-9a-z]*' | head -n 1)"
		'test -n "$artifact"'
		('echo "checkin symlink: $(' + (do $checkin /tmp/secret/file) + " | tr '\\n' ' ')\"")
		('echo "checkin traversal: $(' + (do $checkin $secret_traversal) + " | tr '\\n' ' ')\"")
		('echo "checkout symlink: $(' + (do $checkout /tmp/target/symlink) + " | tr '\\n' ' ')\"")
		('echo "checkout traversal: $(' + (do $checkout $target_traversal) + " | tr '\\n' ' ')\"")
	] | str join "\n"
	let output = tg run --sandbox ...$mounts --executable /bin/sh -- -c $script | complete
	success $output $'the sandboxed process should send the requests with ($backend | to json --raw)'
	let lines = $output.stdout | lines

	# The checkins do not read the secret file.
	for name in ['checkin symlink' 'checkin traversal'] {
		let line = $lines | where { str starts-with $name } | first
		assert (not ($line | str contains '"artifact"')) $'the ($name) should not check in the secret with ($backend | to json --raw): ($line)'
	}

	# The checkouts do not write outside the sandbox.
	assert equal (ls $target | length) 0 $'the target directory should be empty with ($backend | to json --raw)'

	server stop $local
}
