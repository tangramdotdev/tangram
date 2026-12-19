use ../../util/test.nu *

# An empty blob compresses and decompresses back to itself.

let local = server spawn

let blob = "" | tg write | referent node

let compressed = tg compress --format gz $blob | str trim
assert ($compressed != $blob) "the compressed blob should differ from the empty blob"

let decompressed = tg decompress $compressed | str trim
assert equal $decompressed $blob "the decompressed blob should equal the empty blob"
