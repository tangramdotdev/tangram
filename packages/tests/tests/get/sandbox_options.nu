use ../../util/test.nu *

# A sandbox ID resolves without fetching its data and preserves its provenance.
let local = server spawn
let id = "sbx_0000000000000000000000000000"
let reference = $"($id)?path=foo"
assert equal (tg resolve $reference | str trim) $reference
failure (tg resolve $"($id)?get=foo" | complete)
failure (tg get $id | complete)
