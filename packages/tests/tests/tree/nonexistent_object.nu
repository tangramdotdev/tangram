use ../../util/test.nu *

# Displaying a tree for an object that does not exist renders a load failure marker.

let local = server spawn

let output = tg tree --pretty fil_010000000000000000000000000000000000000000000000000000 | complete
snapshot --normalize-ids $output.stdout '
	▧ ? failed to load the object

'
