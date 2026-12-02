use ../../util/test.nu *

# Creating an ignore file in a directory changes which paths beneath the directory the next watched checkin includes.

let local = server spawn

let path = artifact {
	directory: {
		nested: {
			"a.log": 'log'
			"b.txt": 'text'
		}
	}
}
let first = tg checkin --no-tokens --watch $path | referent node

# Ignore the log files and check in immediately.
'*.log' | save ($path | path join directory .gitignore)
let watched = tg checkin --no-tokens --watch $path | referent node
let cold = tg checkin --no-tokens --no-watch $path | referent node
assert ($watched != $first) "ignoring the log files should change the artifact"
assert equal $watched $cold "the watched checkin after creating an ignore file should match a cold checkin"
