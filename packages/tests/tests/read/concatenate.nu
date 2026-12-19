use ../../util/test.nu *

# Reading multiple references concatenates their contents in argument order.

let local = server spawn

let one = "one " | tg write | referent node
let two = "two" | tg write | referent node

let contents = tg read $one $two
assert equal $contents "one two" "the contents should be concatenated in order"
