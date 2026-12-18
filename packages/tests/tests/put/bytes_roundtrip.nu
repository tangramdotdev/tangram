use ../../util/test.nu *

# Putting an object's raw bytes with only the kind flag recomputes the identical content-addressed id.

let local = server spawn

let original = tg put 'tg.file("roundtrip")'
let bytes = tg get $original --bytes

let recomputed = $bytes | tg put --bytes --kind fil
assert ($recomputed == $original) "the recomputed id should match the original"
