use ../../util/test.nu *

let local = server spawn

# Select the runner and its initial token in the requested order.
let created = tg runner create --fields token_id,id,token --json | from json
assert equal ($created | columns) [token_id id token]
assert (($created.token | describe) == string)
assert equal (tg runner get $created.id --fields id | from json | get id) $created.id
assert equal (tg token list --principal $created.id | from json | get id) [$created.token_id]
