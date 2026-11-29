use ../../util/test.nu *

# A watched checkin after a file is rewritten in place with the same size returns the new contents, without waiting for the watcher's events.

let local = server spawn

let path = artifact {
	"a.txt": 'aaaa'
}
tg checkin --no-tokens $path --watch | ignore

# Rewrite the file in place and check it in again, several times.
for contents in ['bbbb' 'cccc' 'dddd' 'eeee'] {
	$contents | save --force ($path | path join 'a.txt')
	let watched = tg checkin --no-tokens $path --watch | referent node
	let cold = tg checkin --no-watch --no-tokens $path | referent node
	assert ($watched == $cold) $"the watched checkin should return the contents ($contents)"
}

# Create a second file in the watched directory, and then rewrite it in place, several times.
for contents in ['ffff' 'gggg' 'hhhh' 'iiii'] {
	$contents | save --force ($path | path join 'b.txt')
	let watched = tg checkin --no-tokens $path --watch | referent node
	let cold = tg checkin --no-watch --no-tokens $path | referent node
	assert ($watched == $cold) $"the watched checkin should return the contents ($contents)"
}

let object = tg get (tg checkin --no-tokens $path --watch | referent node) --blobs --depth=inf --no-tokens --pretty
snapshot $object '
	tg.directory({
	  "a.txt": tg.file({
	    "contents": tg.blob("eeee"),
	  }),
	  "b.txt": tg.file({
	    "contents": tg.blob("iiii"),
	  }),
	})
'
