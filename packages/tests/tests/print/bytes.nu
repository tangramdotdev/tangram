use ../../util/test.nu *

# Display decimal sizes in tables and preserve the exact byte counts in JSON.
let local = server spawn
let contents = '' | fill --character x --width 1500
let id = tg write --no-checkout-pointers $contents
tg index
let size = tg object metadata $id --json | from json | get node.size
assert (tg object metadata $id --table | str contains '1.5 KB')
assert (tg clean --fields objects --table | str contains '1 (1.5 KB)')
tg write --no-checkout-pointers $contents | ignore
assert equal (tg clean --fields objects --json | from json) {objects: {bytes: $size, count: 1}}

# Report the bytes in a checkout separately.
tg write --checkout-pointers $contents | ignore
assert (tg clean --fields checkouts --table | str contains '1 (1.5 KB)')

# List the clean summary fields in alphabetical order.
let record = tg clean --table
let labels = $record | lines | where {str starts-with "│"} | each {split row "│" | get 1 | str trim} | compact --empty
assert equal $labels [Checkouts Objects Processes Responses Sandboxes]
