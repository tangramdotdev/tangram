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
assert equal (tg remote list --raw | from json | get items) $items
for flag in [--all-columns --json --print=json --pretty --compact --table --blobs --depth=1] {
	failure (tg remote list --raw $flag | complete)
}
failure (tg remote list --raw --columns id | complete)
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

let response = tg remote get upstream --raw | from json
assert equal $response.data ($items | first)
failure (tg remote get upstream --raw --fields id | complete)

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

# Raw pages preserve cursors and --all collects the original items into one response.
tg remote put second "http://localhost:9998"
let page = tg remote list --raw --limit 1 | from json
assert equal ($page.items | length) 1
let next = tg remote list --raw --cursor $page.cursor | from json
assert ($next.items.0.id != $page.items.0.id)
let all = tg remote list --raw --all --limit 1 | from json
assert equal $all {items: ($page.items | append $next.items)}

# Show page boundaries across the entire table.
tg remote put third "http://localhost:9997"
let first = tg remote list --limit 1 --raw | from json
let middle = tg --no-quiet remote list --table --columns name,trusted --limit 1 --cursor $first.cursor | complete
success $middle
assert equal $middle.stderr ""
let lines = $middle.stdout | lines
assert ($lines.2 | str contains "┴")
assert ($lines.4 | str contains "┬")
assert ($lines.6 | str contains "┴")
assert equal ($lines.3 | str trim --char '│' | str trim) "..."
assert equal $lines.3 $lines.7
assert equal ($lines | each { str length --grapheme-clusters } | uniq | length) 1
assert equal (tg remote list --table --all --cursor $first.cursor | lines | where {str contains "..."} | length) 1
assert not (tg remote list --table --all --limit 1 | str contains "...")

# Reject invalid selections before executing the command.
failure (tg remote list --columns id,id | complete)
failure (tg remote list --columns unknown | complete)
failure (tg remote list --columns name --all-columns | complete)
failure (tg remote get upstream --fields name,name | complete)
failure (tg remote get upstream --fields unknown | complete)
failure (tg remote get upstream --all-fields | complete)
assert (tg remote list --help | str contains "trusted")
assert (tg remote get --help | str contains "principal")
