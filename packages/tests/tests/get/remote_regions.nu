use ../../util/test.nu *

# The remote's west server can reach east, but only east has these files.
let instance = instance --cloud --primary-region east --regions [{ name: east } { name: west } { name: north }]
let east = server spawn --instance $instance --region east --url (instance region url $instance east) --name east
let file = tg put 'tg.file("east")' | referent node
let other = tg put 'tg.file("other")' | referent node
tg index
let north = server spawn --instance $instance --region north --url (instance region url $instance north) --name north
let west = server spawn --instance $instance --region west --url (instance region url $instance west) --name west
failure (tg object get --location 'local(west)' $file | complete)

let client = server spawn --name client --config {
	remotes: { entries: { default: { url: $west.url } } }
}

# Keep the caller's region selection when forwarding either form of GET.
failure (tg get --location 'remote(west)' $file | complete)
failure (tg object get --location 'remote(west)' $file | complete)
failure (tg object get --location 'remote(west,north)' $other | complete)
failure (tg get --location 'remote(west,north)' $other | complete)
success (tg get --location 'remote(east)' $file | complete)
success (tg object get --location 'remote(west,east)' $other | complete)
