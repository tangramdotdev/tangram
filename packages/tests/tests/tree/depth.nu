use ../../util/test.nu *

# The depth flag limits the tree to the given number of levels below the root.

let local = server spawn

let path = artifact {
	tangram.ts: 'export default function () { return 42; }'
}
tg tag root $path

let output = tg tree root --depth 1
snapshot --normalize-ids $output '
	root
	└╴dir_010000000000000000000000000000000000000000000000000000
'

# An explicit infinite depth has the same effect as omitting the limit.
assert equal (tg tree -D inf root) (tg tree root)
assert equal (tg view --mode inline --expand-tags --expand-objects --depth inf root) (tg view --mode inline --expand-tags --expand-objects root)
