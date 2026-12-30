use ../../util/test.nu *

# Pulling an object by id fetches it from the remote and makes it present locally.

let remote = server spawn --cloud --name remote
let local = server spawn --name local
tg remote put default $remote.url

let id = tg --url $remote.url put 'tg.file("pulled object")' | referent node

# The object is absent locally before the pull.
let before = tg object get --local $id | complete
failure $before "the object should be absent locally before the pull"

let output = tg --no-quiet pull $id | complete
success $output
assert equal $output.stdout ""
assert equal $output.stderr ""

# The object is present locally after the pull.
let after = tg object get --local $id | complete
success $after "the object should be present locally after the pull"

# A second pull can use the local copy.
let local_output = tg --no-quiet pull $id | complete
success $local_output
assert equal $local_output.stdout ""
assert equal $local_output.stderr ""
