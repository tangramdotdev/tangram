use ../../util/test.nu *

# Creating and writing secrets support raw output and field selection.

let local = server spawn
let created = "first" | tg secret create --raw key | from json
let data = tg secret get key | from json
assert equal $created { data: $data }
let written = "second" | tg secret write --raw key | from json
assert equal $written { data: $data }

let selected = "first" | tg secret create --fields name,id other | from json
assert equal ($selected | columns) [name id]
assert equal $selected.name "other"
let written = "second" | tg secret write --fields name,id other | from json
assert equal $written $selected
let table = "third" | tg secret write --table key
assert equal $table (tg secret get --table key)

failure ("value" | tg secret create --algorithm sha256 new | complete)
failure ("value" | tg secret write --algorithm sha256 key | complete)
assert equal (tg secret read key) "third"
