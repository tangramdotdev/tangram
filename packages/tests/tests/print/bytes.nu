use ../../util/test.nu *

# Display decimal sizes in tables and preserve the exact byte counts in JSON.
let local = server spawn
let contents = '' | fill --character x --width 1500
let id = tg write --no-checkout-pointers $contents
tg index
let size = tg object metadata $id --json | from json | get node.size
assert (tg object metadata $id --table | str contains '1.5 KB')
assert (tg clean --fields object_bytes --table | str contains '1.5 KB')
tg write --no-checkout-pointers $contents | ignore
assert equal (tg clean --fields object_bytes --json | from json) {object_bytes: $size}

# Report the bytes in a checkout separately.
tg write --checkout-pointers $contents | ignore
assert (tg clean --fields checkout_bytes --table | str contains '1.5 KB')
