use ../../util/test.nu *

# Watches have wch_ IDs and support ls, get, delete, and touch by ID and by path.

let local = server spawn

let path_a = artifact {
	tangram.ts: 'export default () => "a";'
}
let path_b = artifact {
	tangram.ts: 'export default () => "b";'
}

# Create one watch on path_a and one on path_b.
tg checkin --no-tokens --watch --no-checkout-pointers --no-lock $path_a | ignore
tg checkin --no-tokens --watch --no-checkout-pointers --no-lock $path_b | ignore

let all = tg watch ls | from json
assert equal ($all | length) 2
assert ($all | all { |watch| $watch.id | str starts-with "wch_" }) "watch ids should use the wch_ prefix"

# Filter ls by exact path.
let only_a = tg watch ls $path_a | from json
assert equal ($only_a | length) 1
assert equal ($only_a | first | get path) $path_a
let id_a1 = ($only_a | first | get id)

# Get by ID and by path when unique.
let by_id = tg watch get $id_a1 | from json
assert equal $by_id.id $id_a1
assert equal $by_id.path $path_a
let by_path = tg watch get $path_a | from json
assert equal $by_path.id $id_a1
assert equal $by_path.path $path_a

# Add a second watch with different options on path_a.
tg checkin --no-tokens --watch --no-checkout-pointers --no-lock --no-solve $path_a | ignore
let on_a = tg watch ls $path_a | from json
assert equal ($on_a | length) 2 "different option sets should coexist on the same path"
let id_a2 = ($on_a | where id != $id_a1 | first | get id)

# Getting by path fails with an error listing all matching IDs when several watches match.
let multi = tg watch get $path_a | complete
failure $multi "get by path should fail when multiple watches match"
assert ($multi.stderr | str contains $id_a1) "error should list first matching watch id"
assert ($multi.stderr | str contains $id_a2) "error should list second matching watch id"

# Getting by specific ID still succeeds.
let got_a2 = tg watch get $id_a2 | from json
assert equal $got_a2.id $id_a2
assert equal $got_a2.options.solve false

# Pagination across multiple watches at the same path returns all watches without duplicates.
let page1 = tg watch ls --limit 1 --verbose | from json
assert equal ($page1.data | length) 1
let page2 = tg watch ls --limit 1 --cursor $page1.cursor --verbose | from json
assert equal ($page2.data | length) 1
let page3 = tg watch ls --limit 1 --cursor $page2.cursor --verbose | from json
assert equal ($page3.data | length) 1
assert (($page3 | get -o cursor) == null)
let paged_ids = ([$page1.data.0.id $page2.data.0.id $page3.data.0.id] | sort)
let all_ids = (tg watch ls | from json | get id | sort)
assert equal $paged_ids $all_ids

# Delete by ID removes only that watch.
success (tg watch delete $id_a1 | complete)
let remaining_a = tg watch ls $path_a | from json
assert equal ($remaining_a | get id) [$id_a2]

# Recreate the first watch, then delete by path removes every watch on that path without touching path_b.
tg checkin --no-tokens --watch --no-checkout-pointers --no-lock $path_a | ignore
assert equal (tg watch ls $path_a | from json | length) 2
success (tg watch delete $path_a | complete)
assert (tg watch ls $path_a | from json | is-empty)
assert equal (tg watch ls | from json | get path) [$path_b]

# Getting a deleted ID or path fails.
failure (tg watch get $id_a1 | complete)
failure (tg watch get $path_a | complete)
