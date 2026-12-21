use ../../util/test.nu *

# Organization usage is available by id and specifier.

let root_token = random chars
let local = server spawn --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	usage: true,
}
let alice = tg login --raw --name alice | from json
let organization = tg organization create acme | from json

let by_id = tg organization usage $organization.id | from json
let by_specifier = tg usage acme | from json
assert ($by_id == $by_specifier)
let period = tg usage acme --fields end,start --json | from json
assert equal ($period | columns) [end start]
assert equal $period.end $by_id.period.end
assert equal $period.start $by_id.period.start
assert equal (tg organization usage $organization.id --fields end,start --json | from json) $period
assert ($by_id.object_count == 0)
assert ($by_id.object_size == 0)
assert ($by_id.process_count == 0)

let object = tg put 'tg.file("owned through a tag")' | referent node
tg tag put -p acme/owned $object
tg --token $root_token index --database --usage

let usage = tg organization usage $organization.id | from json
assert ($usage.object_count >= 1) "the tag should add the object to the organization's storage"
assert ($usage.object_size > 0)
