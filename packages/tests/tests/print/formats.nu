use ../../util/test.nu *

let local = server spawn --now '2026-01-01T00:00:00Z'

# Check the structured defaults and explicit overrides on a pipe.
let output = tg clock get
assert equal $output '{"now":"2026-01-01T00:00:00Z"}'
assert equal (tg clock get --json) $output
assert equal (tg clock get --print=json) $output
assert equal (tg clock get --compact) $output
let pretty = tg clock get --pretty
snapshot $pretty '
	{
	  "now": "2026-01-01T00:00:00Z"
	}
'
let table = tg clock get --table
assert equal (tg clock get --print=table) $table
snapshot $table '
	╭─────┬──────────────────────╮
	│ Now │ 2026-01-01T00:00:00Z │
	╰─────┴──────────────────────╯
'

# Reject ambiguous and unsupported selections.
failure (tg clock get --table --json | complete)
failure (tg clock get --print=table --json | complete)
failure (tg clock get --table --print=json | complete)
failure (tg clock get --print=tgon | complete)
failure (tg clock get --print=string | complete)
failure (tg clock get --pretty --compact | complete)
failure (tg clock get --indent | complete)

# An unsupported format must not change the clock.
failure (tg clock advance --print=string 1h | complete)
assert equal (tg clock get) $output

# Each command advertises and accepts only the formats it can render.
let id = tg put 'tg.file("formats")' | referent node
let help = tg resolve --help
assert ($help | str contains 'json, tgon')
for flag in [--table --print=string --depth --blobs] {
	assert not ($help | str contains $flag)
	failure (tg resolve $id $flag | complete)
}
assert equal (tg resolve $id --print=json | from json) $id
assert equal (tg resolve $id --print=tgon) $id
failure (tg clock get --depth=1 | complete)
failure (tg ps --blobs | complete)
failure (tg whoami --table | complete)
failure (tg build -d --depth=1 $id | complete)
