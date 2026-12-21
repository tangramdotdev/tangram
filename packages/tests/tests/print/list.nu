use ../../util/test.nu *

let local = server spawn

# A table can show column headers before any rows exist.
assert equal (tg remote list | from json) []
let empty = tg remote list --table
snapshot $empty '
	╭────╮
	│ ID │
	├────┤
	╰────╯
'

# The default projection contains only the ID, while the response contains the full remote.
tg remote put upstream "http://localhost:9999"
let id = tg remote get upstream --json | from json | get id
let items = tg remote list --all-columns | from json
assert equal (tg remote list --json | from json) [{id: $id}]
assert equal ($items | get id) [$id]
assert equal (tg remote list --verbose --json | from json | get items) $items
assert equal (tg remote list --all-columns --verbose --json | from json | get items) $items
let table = tg remote list --all-columns --table
assert ($table | str contains "│ NAME")
assert ($table | str contains "upstream")
assert ($table | str contains "http://localhost:9999")
assert equal $table (tg remote list --all-columns --print=table)

# Select columns and fields in the requested order, including the ID.
let columns = tg remote list --columns url,id,name --json | from json
assert equal ($columns | columns) [url id name]
assert equal ($columns | first) {url: "http://localhost:9999", id: $id, name: upstream}
assert equal (tg remote list --columns id --json | from json) [{id: $id}]
let fields = tg remote get upstream --fields name,id --json | from json
assert equal ($fields | columns) [name id]
assert equal $fields {name: upstream, id: $id}

let response = tg remote get upstream --verbose --fields name,id --json | from json
assert equal $response.data $fields
assert equal ($response.data | columns) [name id]

let header = tg remote list --columns url,id,name --table | lines | get 1
assert equal ($header | split row "│" | str trim | compact --empty) [URL ID NAME]
let record = tg remote get upstream --fields name,id --table | lines | where {str starts-with "│"}
assert equal ($record | each {split row "│" | get 1 | str trim}) [Name ID]
let record = tg remote get upstream --table | lines | where {str starts-with "│"}
assert equal ($record | each {split row "│" | get 1 | str trim}) [ID Name Principal Trusted URL]

# Serde omits the root principal but preserves an explicit false value.
assert equal (tg remote get upstream --fields principal,trusted --json | from json) {trusted: false}
assert equal (tg remote get upstream --fields principal --json | from json) {}
assert equal (tg remote list --columns principal,trusted --json | from json) [{trusted: false}]
let table = tg remote list --columns principal,trusted --table
assert ($table | str contains "root")

# Keep the cursor and the requested column order together.
tg remote put second "http://localhost:9998"
let page = tg remote list --verbose --columns url,id --limit 1 --json | from json
assert equal ($page.items | columns) [url id]
assert equal ($page.items | length) 1
let next = tg remote list --verbose --columns url,id --cursor $page.cursor --json | from json
assert ($next.items.0.id != $page.items.0.id)
let table = tg remote list --verbose --columns url,id --limit 1 --table
assert ($table | str contains "│ Cursor")
assert equal ($table | lines | get 1 | split row "│" | str trim | compact --empty) [URL ID]

# Reject invalid selections before executing the command.
failure (tg remote list --columns id,id | complete)
failure (tg remote list --columns unknown | complete)
failure (tg remote list --columns name --all-columns | complete)
failure (tg remote get upstream --fields name,name | complete)
failure (tg remote get upstream --fields unknown | complete)
failure (tg remote get upstream --all-fields | complete)
assert (tg remote list --help | str contains "trusted")
assert (tg remote get --help | str contains "principal")
