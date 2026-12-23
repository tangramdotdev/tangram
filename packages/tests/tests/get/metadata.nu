use ../../util/test.nu *

# Metadata is included only in the complete client response.

let local = server spawn

let file = tg put 'tg.file("metadata")' | referent node
tg index

failure (tg get $file --metadata | complete)
failure (tg object get $file --metadata | complete)
let output = tg --no-quiet get $file --metadata --raw | complete
success $output
let response = $output.stdout | from json
assert equal $response.kind object
assert equal $response.value.metadata.subtree.count 2
assert not ($output.stderr | str contains '"subtree"')
