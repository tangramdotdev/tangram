use ../../util/test.nu *

# Availability belongs to the complete client response.

let local = server spawn

let file = tg put 'tg.file("available")' | referent node
let path = artifact {
	tangram.ts: 'export default function () { return tg.file("available"); }'
}
let build = tg build --detach --raw $path | from json
tg wait $build.process
tg index

failure (tg get $file --availability | complete)
failure (tg object get $file --availability | complete)
failure (tg process get $build.process --availability | complete)
failure (tg process get $build.process --metadata | complete)
let object = tg get $file --availability --raw | from json
assert $object.value.availability.subtree
let process = tg process get $build.process --availability --raw | from json
assert equal $process.data.status finished
assert $process.availability.subtree
