use ../../util/test.nu *

# tg sandbox list lists started sandboxes by default, and a destroyed sandbox remains listed with the destroyed status.

let local = server spawn

let sandbox = tg sandbox create --no-network --ttl 5m --raw | from json | get data.id
tg index

# The started sandbox is listed by default.
let started = tg sandbox list | from json | get id
assert ($sandbox in $started) "a started sandbox should be listed by default"

# Select properties from the sandbox and its list entry.
let record = tg sandbox get $sandbox --table
assert equal $record (tg get $sandbox --table)
let fields = tg sandbox get $sandbox --fields status,id,boot,time_to_live --json | from json
assert equal ($fields | columns) [status id time_to_live]
assert ($record | str contains "│ Boot")
let table = tg sandbox list --columns id,boot --table
assert equal ($table | lines | get 3 | split row "│" | get 2 | str trim) "0"
let plain = tg sandbox get $sandbox --json | from json
assert equal $plain.id $sandbox
let response = tg get $sandbox --raw | from json
assert equal $response.kind sandbox
assert equal $response.value.data $plain
assert equal (tg sandbox status $sandbox --raw | from json) started
let rows = tg sandbox list --columns status,id,boot,time_to_live --json | from json
assert equal ($rows | where id == $sandbox | first) $fields
assert equal (tg get $sandbox --fields status,id,boot,time_to_live --json | from json) $fields

# Destroy the sandbox.
tg sandbox destroy $sandbox
tg wait $sandbox | ignore
tg index

# The destroyed sandbox is listed only with the destroyed status or any status.
let started = tg sandbox list | from json | get id
assert ($sandbox not-in $started) "a destroyed sandbox should not be listed by default"
let destroyed = tg sandbox list --status destroyed --all-columns | from json
let listed = $destroyed | where id == $sandbox
assert equal ($listed | length) 1 "a destroyed sandbox should be listed with the destroyed status"
assert equal ($listed | first | get status) destroyed
let any = tg sandbox list --any-status | from json | get id
assert ($sandbox in $any) "a destroyed sandbox should be listed with any status"

# Reject conflicting status filters.
failure (tg sandbox list --any-status --status=destroyed | complete)
