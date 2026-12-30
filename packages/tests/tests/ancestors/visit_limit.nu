use ../../util/test.nu *

# A page can end in the middle of a path before finding the first process.
let local = server spawn --config { verification: { permissions: { max_ancestor_visits: 1 } } }
let path = artifact { tangram.ts: 'export default () => tg.directory({ file: tg.file("hello") });' }
let process = tg build --detach $path | referent node
let directory = (tg wait $process | from json).output.value | referent node
tg index
let file = tg object children $directory | from json | first | referent node

let first = tg ancestors $file --until process --raw | from json
assert equal $first.paths []
assert equal $first.next [$directory]
let second = tg ancestors $file --until process --after ($first.next | str join ',') --raw | from json
assert equal $second.paths [[$process $directory]]
let paths = tg ancestors $file --until process --all --json | from json
assert equal $paths [[$process $directory]]
