use ../../util/test.nu *

# The cpu and memory options are reflected when getting the sandbox.

# The cpu and memory options require container or vm isolation, which is unavailable under the seatbelt isolation used on macOS.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let directory = project_quota_directory
let local = server spawn --directory $directory

let id = tg sandbox create --wait --cpu 1 --memory 268435456 | referent node

let sandbox = tg sandbox get $id | from json
assert equal $sandbox.cpu { max: 1 } "the cpu option should be reflected"
assert equal $sandbox.memory { max: 268435456 } "the memory option should be reflected"
assert equal $sandbox.status "started" "the sandbox should be started"

assert (tg sandbox get $id --fields memory --table | str contains '268.4 MB')

tg sandbox destroy $id
