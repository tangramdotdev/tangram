use ../../util/test.nu *

let local = server spawn
let path = artifact { tangram.ts: 'export default () => "hello";' }
let first = tg --no-quiet build $path | complete
success $first
assert ($first.stderr | str contains "info pcs_") $first.stderr
assert not ($first.stderr | str contains "✦")
tg index
let second = tg --no-quiet build $path | complete
success $second
assert ($second.stderr | str contains "info ✦ pcs_") $second.stderr
assert equal $second.stdout $first.stdout
