use ../../util/test.nu *

# A written blob can be read immediately by ID.

let local = server spawn
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand

let output = (
	'hello'
	| into binary
	| http post
		--headers { 'Content-Type': 'application/octet-stream' }
		--unix-socket $socket
		'http://localhost/write'
)
assert equal (tg read ($output.blob | referent node)) 'hello'
