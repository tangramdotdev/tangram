use ../../util/test.nu *

# The fields flag restricts the health to the requested comma separated fields.

let local = server spawn

let health = tg health --fields processes,version | from json
assert equal ($health | columns) [processes version] "only the requested fields should be returned"

let health = tg health --fields version | from json
assert equal ($health | columns) [version] "a single requested field should be returned alone"

# Render the same top-level fields by default and with explicit field selection.
def labels [] {
	$in | lines | where {str starts-with "│"} | each {split row "│" | get 1 | str trim} | compact --empty
}
let table = tg health --table
assert equal ($table | labels) [Database Diagnostics Processes Version]
assert equal (tg health --fields version,processes --table | labels) [Version Processes]
assert ($table | str contains '"started"')
assert ($table | str contains "[]")

# Pretty-print nested JSON in the record without changing the compact default.
let compact = tg health --fields database --table --compact
assert ($compact | str contains '"available_connections":')
let pretty = tg health --fields database --table --pretty
assert ($pretty | str contains '│ Database │ { ')
assert ($pretty | str contains '│   "available_connections": ')
