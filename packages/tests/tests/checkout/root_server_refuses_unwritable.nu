use ../../util/test.nu *

# A server that runs as root refuses to check out to a directory that the user who asked cannot write to.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

let server = server spawn --root
let id = tg checkin (artifact 'Hello, World!')

# Create a directory of root that only root can write to.
let directory = mktemp --directory | path join 'root'
sudo -n install -d -m 755 $directory

let path = $directory | path join 'file'
let output = tg checkout $id --path $path | complete
failure $output 'the checkout should be refused'
assert (not ($path | path exists)) 'the server should not create the file'
