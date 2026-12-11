use ../../util/test.nu *

# With concurrent object puts, an object that is put is indexed, and its metadata can be read after indexing.

let local = server spawn --config { object: { put: { concurrent: true } } }
let id = tg put --no-tokens 'tg.file("concurrent")' | referent node
tg index
let metadata = tg object metadata $id | from json
assert ($metadata.node.size > 0) "the object should be indexed"
