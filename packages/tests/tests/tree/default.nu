use ../../util/test.nu *

# Use the current directory when the reference is omitted.
let local = server spawn
let path = artifact {
	tangram.ts: 'export default function () { return 42; }'
}
cd $path
assert equal (tg tree) (tg tree .)
let root = tg tree --depth 0
assert equal $root (tg tree . --depth 0)
assert ($root | str starts-with "dir_")
