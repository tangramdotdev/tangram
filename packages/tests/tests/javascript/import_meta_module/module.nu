use ../../../util/test.nu *

# import.meta.module refers to the module's own source; empty referent options are omitted.

let local = server spawn

let path = artifact {
	tangram.ts: 'export default function () { return import.meta.module; }'
}

let id = tg checkin ($path | path join tangram.ts) | referent node
let output = tg build $id
assert equal ($output | str trim) ('tg.module({"kind":"typescript","referent":{"node":' + $id + '}})')
