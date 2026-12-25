use ../../util/test.nu *

# Argument parsing rejects malformed mounts.

let local = server spawn

let output = tg sandbox create --mount "::bad::" | complete
failure $output
snapshot --normalize $output.stderr r#'
	error: invalid value '::bad::' for '--mount': expected an absolute path

	For more information, try '--help'.

'#
