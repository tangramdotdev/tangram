use ../../util/test.nu *

# Publishing fails promptly when the remote server is not running.

let remote = server spawn --cloud --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}
let path = artifact {
	tangram.ts: '
		export default function () { return "Hello, World!"; }

		export let metadata = {
			tag: "test-pkg/1.0.0",
		};
	'
}

# Kill the remote server.
let pid = server_pid $remote.directory
kill --signal 2 $pid
wait_for_exit $pid "the remote should stop"

let output = tg publish $path | complete
failure $output
# The local destination can return its header before the source fails, moving the same error into the stream.
let stderr = $output.stderr | str replace --regex '-> failed to pull the ancestors\n' ''
snapshot --normalize --redact [$path $remote.url $remote.directory ($remote.directory | path expand)] $stderr '
	error an error occurred
	-> failed to put local tag
	   tag = test-pkg/1.0.0
	-> the request failed
	   status = 500 Internal Server Error
	-> the push or pull failed too many times in a row
	-> failed to create the source stream
	-> failed to send the request
	-> failed to resolve the socket path
	   path = <redacted>/socket
	-> No such file or directory (os error 2)

'
