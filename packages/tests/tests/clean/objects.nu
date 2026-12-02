use ../../util/test.nu *

# Cleaning removes objects unreachable from any tag while retaining tagged objects and their transitive children.

let local = server spawn

# Store the leaves, then store the directories that refer to them.
def put-directory [entries: record] {
	let entries = $entries | transpose name id | each { |entry| $'"($entry.name)":($entry.id)' } | str join ','
	tg put --no-tokens ('tg.directory({' + $entries + '})') | referent node
}

let e_id = tg put --no-tokens 'tg.file("e")' | referent node
let f_id = tg put --no-tokens 'tg.file("f")' | referent node
let g_id = tg put --no-tokens 'tg.file("g")' | referent node
let h_id = tg put --no-tokens 'tg.file("h")' | referent node
let b_id = put-directory { f: $f_id }
let c_id = put-directory { g: $g_id }
let d_id = put-directory { h: $h_id }
let a_id = put-directory { b: $b_id, c: $c_id, d: $d_id, e: $e_id }

# Tag c and h.
tg tag c $c_id
tg tag h $h_id

# Clean.
tg clean

# Verify which objects were cleaned.
let a_get = tg object get $a_id | complete
failure $a_get

let b_get = tg object get $b_id | complete
failure $b_get

tg object get $c_id

let d_get = tg object get $d_id | complete
failure $d_get

let e_get = tg object get $e_id | complete
failure $e_get

let f_get = tg object get $f_id | complete
failure $f_get

tg object get $g_id

tg object get $h_id
