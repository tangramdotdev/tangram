use ../../util/test.nu *

# A server that runs as root refuses to check in a file that only root can read for a user who cannot read it, and checks in the user's own file.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

let server = server spawn --root

# Create a file that only root can read in a directory of the user.
let directory = mktemp --directory
let path = $directory | path join 'secret'
sudo -n sh -c 'printf secret > "$1" && chmod 600 "$1"' sh $path

let output = tg checkin $path | complete
failure $output 'the checkin should be refused'
assert ($output.stderr | str contains 'Permission denied')

# The user's own file is checked in.
let path = $directory | path join 'own'
'own' | save $path
let id = tg checkin $path | referent node
assert equal (tg read $id) 'own'
