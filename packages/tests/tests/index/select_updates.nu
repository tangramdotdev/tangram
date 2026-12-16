use ../../util/test.nu *

# Hold the storage and metadata queue while writing a directory and a named node.
let local = server spawn --config { advanced: { checkpoints: true } }
let watch = tg checkpoint watch indexer.update.storage_and_metadata.batch | from json | get watch
tg checkpoint wait indexer.update.storage_and_metadata.batch $watch | ignore
let file = tg put --no-tokens 'tg.file("hello")' | referent node
let directory = { entries: { file: $file } } | to json --raw | tg object put --no-tokens --bytes --kind directory | referent node
let group = tg group create --create-ancestors project/team | from json

# The database writes and permission updates can complete without waiting for the directory metadata.
tg index --database --no-updates
tg index --updates permission
let indexed = tg get project/team | from json
assert equal $indexed.id $group.id

# Deleting a named checkout requires only the database and index writes.
let path = tg checkout project/team | str trim
assert ($path | path exists)
success (timeout 10s tg group delete project/team | complete)
assert not ($path | path exists)

# Wait for the directory metadata after releasing the queue.
tg checkpoint unwatch indexer.update.storage_and_metadata.batch $watch
tg index --updates permission,storage_and_metadata
let metadata = tg object metadata $directory | from json
assert equal $metadata.subtree.count 3
