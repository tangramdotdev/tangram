use ../util/test.nu *

# Outdated reports a dependency pinned below its latest compatible and latest available versions, in both text and JSON output, matching the snapshots.

let local = server spawn

# Write the artifact to a temp.
let path = artifact 'Hello, World!'

# Check in.
let id = tg checkin --no-tokens $path | referent node

# Tag it a couple times.
for version in ["1.0.0" "1.1.0" "2.0.0"] {
	tg tag put -p $"hello/($version)" $id
}

# Create another dependency that is already on the latest version.
let another = artifact 'Hello again!'
let another_id = tg checkin --no-tokens $another | referent node
tg tag put -p "another/1.0.0" $another_id

# Create something that uses it.
let path = artifact {
	tangram.ts: '
		import another from "another/^1.0";
		import hello from "hello/^1.0";
	'
}

tg checkin --no-tokens $path | referent node
let output = (
	do --env {
		cd $path
		tg outdated --table .
	}
	| str trim
)
snapshot $output '
	╭─────────────┬───────────────────┬─────────────┬────────────╮
	│ CURRENT     │ COMPATIBLE        │ LATEST      │ REFERRER   │
	├─────────────┼───────────────────┼─────────────┼────────────┤
	│ hello/1.1.0 │ latest compatible │ hello/2.0.0 │ tangram.ts │
	╰─────────────┴───────────────────┴─────────────┴────────────╯
'

let output = (
	do --env {
		cd $path
		tg outdated --json --pretty .
	}
)
snapshot $output '
	[
	  {
	    "current": "hello/1.1.0",
	    "compatible": "hello/1.1.0",
	    "latest": "hello/2.0.0",
	    "referrer": {
	      "node": null,
	      "options": {
	        "path": "tangram.ts"
	      }
	    }
	  }
	]
'
