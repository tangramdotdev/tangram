use ../../util/test.nu *

# Requesting an invalid health field is an error.

let local = server spawn

let output = tg health --fields bogus | complete
failure $output
assert ($output.stderr | str contains "bogus")
