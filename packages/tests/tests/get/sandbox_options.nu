use ../../util/test.nu *

# A sandbox ID resolves without fetching its data and preserves its provenance.
let local = server spawn
let id = "sbx_0000000000000000000000000000"
let reference = $"($id)?path=foo"
assert equal (tg resolve $reference | str trim) $reference
failure (tg resolve $"($id)?get=foo" | complete)
failure (tg get $id | complete)

let result = tg resolve $reference --raw | from json
assert equal ($result.referent | referent option path) foo
let sandbox = tg sandbox create --no-network --raw | from json | get data.id
let resolved = tg resolve $"($sandbox)?path=foo" --raw | from json
assert equal ($resolved.referent | referent option path) foo
failure (tg get $"($sandbox)?get=foo" | complete)
assert equal (tg get $sandbox --raw | from json | get value.data.id) $sandbox
tg sandbox destroy $sandbox
