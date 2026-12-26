use ../../util/test.nu *

# Putting a process with input that is not valid process data fails with a deserialization error.

let local = server spawn

let output = tg put --kind process "not json" | complete
failure $output
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to deserialize the data
	-> Syntax: unexpected character at line 1 column 3

'
