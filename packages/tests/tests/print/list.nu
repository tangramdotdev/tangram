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

# Expansion and verbosity select the data independently of the format.
tg remote put upstream "http://localhost:9999"
let id = tg remote get upstream --json | from json | get id
let items = tg remote list --expand | from json
assert equal ($items | get data.id) [$id]
assert equal (tg remote list --expand --verbose --json | from json | get data) $items
let table = tg remote list --expand --table
assert ($table | str contains "│ NAME")
assert ($table | str contains "upstream")
assert ($table | str contains "http://localhost:9999")
assert equal $table (tg remote list --expand --print=table)
