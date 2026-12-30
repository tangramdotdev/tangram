use ../../util/test.nu *

# Only the east index knows the directory containing this file.
let instance = instance --cloud --primary-region east --regions [{ name: east } { name: west }]
let east = server spawn --instance $instance --region east --url (instance region url $instance east) --name east
let directory = tg put 'tg.directory({ "file": tg.file("east") })' | referent node
let file = tg object children $directory | from json | first | referent node
let root = tg put ('tg.directory({ "nested": ' + $directory + ' })') | referent node
tg index
let west = server spawn --instance $instance --region west --url (instance region url $instance west) --name west
assert equal (tg ancestors $file --local --json | from json) []
assert equal (tg ancestors $file --location 'local(east)' --until directory --json | from json) [[$directory]]

# Preserve the requested region when forwarding through a remote.
let client = server spawn --name client --config {
	remotes: { entries: { default: { url: $west.url } } }
}
assert equal (tg ancestors $file -r --json | from json) []
assert equal (tg ancestors $file --location 'remote(east)' --until directory --json | from json) [[$directory]]

# Read parents from the selected index at every level.
let tree = tg tree --ancestors --location 'remote(east)' $file | ansi strip
assert ($tree | str contains $directory)
assert ($tree | str contains $root)
