use ../../util/test.nu *

# Replacing a remote invalidates its responses for every region selection.
let instance = instance --primary-region west --regions [{ name: west }, { name: east }]
let west = server spawn --instance $instance --region west --name west --url (instance region url $instance west)
let east = server spawn --instance $instance --region east --directory (mktemp -d) --name east --url (instance region url $instance east)
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $west.url }, other: { url: $west.url } } }
}
let blob = tg --url $west.url put 'tg.blob("hello")' | referent node
tg --url $west.url tag example $blob

# A response for west alone cannot satisfy a request for east and west.
tg get --location='remote(west)' example | ignore
failure (tg get --cached --location='remote(east,west)' example | complete)
tg get --location='remote(east,west)' example | ignore
tg get --location='remote:other(west)' example | ignore

# Putting the same URL keeps the responses.
tg remote put default $west.url
for location in ['remote(west)' 'remote(east,west)' 'remote:other(west)'] {
	success (tg get --cached --location $location example | complete)
}

# Replacing the default remote preserves the other remote's responses.
tg remote put default $east.url
for location in ['remote(west)' 'remote(east,west)'] {
	failure (tg get --cached --location $location example | complete)
}
success (tg get --cached --location='remote:other(west)' example | complete)
