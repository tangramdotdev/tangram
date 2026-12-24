use ../../util/test.nu *

# The final stdout write can fail after the CLI has already queued the bytes.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires /dev/full'
}

let local = server spawn
let blob = 'contents' | tg write
let result = ^sh -c 'exec tg object get --bytes "$1" > /dev/full' sh $blob | complete
failure $result
assert ($result.stderr | str contains 'No space left on device') $result.stderr
