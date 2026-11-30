use ../../util/test.nu *

# Deleting a watch on a path that has no watch fails with a missing-watch error.

let local = server spawn

let path = artifact 'test'

let output = tg watch delete $path | complete
failure $output
snapshot --normalize --redact $path $output.stderr '
	error an error occurred
	-> failed to delete the watch
	   watch = <redacted>
	-> failed to find the watch
	   watch = <redacted>

'
