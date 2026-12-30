use ../../util/test.nu *

# Only east has the object. Keep its read in flight while west answers for the same ID.
let instance = instance --cloud --primary-region east --regions [{ name: east } { name: west }]
let east = server spawn --instance $instance --region east --name east --url (instance region url $instance east) --config { checkpoints: true }
let file = tg put 'tg.file("east")' | referent node
tg index
let expected = tg object get --location 'local(east)' $file | complete | get stdout
let west = server spawn --instance $instance --region west --name west --url (instance region url $instance west)
let client = server spawn --name client --config {
	remotes: { entries: { default: { url: $west.url } } }
}

let watch = checkpoint watch object.get.local --url $east.url --params { id: $file }
let read = job spawn {
	let id = job id
	tg object get --location 'remote(east)' $file | complete | job send --tag $id 0
}
checkpoint wait $watch | ignore
let miss = timeout 10s tg object get --location 'remote(west)' $file | complete
checkpoint unwatch $watch
let hit = job recv --tag $read --timeout 10sec
failure $miss
assert ($miss.stderr | str contains 'failed to find the object') $miss.stderr
success $hit
assert equal $hit.stdout $expected
