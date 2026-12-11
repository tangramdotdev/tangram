use ../../util/test.nu *

# With concurrent object puts, a written blob whose writes claim only their nodes is fully available once it is indexed, because the index derives each stored subtree from its children.

let local = server spawn --config { object: { put: { concurrent: true } } }
let blob = random binary 1mb | tg write --no-tokens | referent node
tg index
let children = tg object children $blob | from json
assert (($children | length) > 0) "the blob should have children"
let availability = tg object availability $blob | from json
assert equal $availability.subtree true "the blob's subtree should be available"
