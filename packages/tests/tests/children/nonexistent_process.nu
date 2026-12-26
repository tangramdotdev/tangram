use ../../util/test.nu *

# Getting the children of a process by a well formed id that does not exist fails.

let local = server spawn --config { control: { read_timeout: 0.25 } }

let output = tg process children pcs_010000000000000000000000000000000000000000000000000000 | complete
failure $output
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to get the process children
	   id = pcs_010000000000000000000000000000000000000000000000000000
	-> failed to find the process, or to prove permission to it

'
