use ../../util/test.nu *

# A checkin with checkout pointers that hashes each file's copy checks in a file that is modified after it is copied as it was copied.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
	checkin: {
		hash: 'copy'
	}
}

let path = artifact {
	directory: {
		"a.txt": 'a'
	}
}
let directory = $path | path join directory

# Hold a checkin after it copies and hashes the file, modify the file, and let the checkin check it out.
let copy = checkpoint watch checkin.checkout.copy --params { path: $directory }
let checkin = job spawn {
	let job_id = job id
	let output = tg checkin --no-watch --no-tokens $directory | complete
	$output | job send --tag $job_id 0
}
let hit = checkpoint wait $copy
'b' | save --force ($directory | path join a.txt)
checkpoint continue $copy $hit.hit
checkpoint unwatch $copy
let output = job recv --tag $checkin --timeout 10sec
success $output "the checkin of a file that is modified during the checkin should succeed"
let id = $output.stdout | referent node

# The checked-in artifact is the artifact of the file as it was copied.
let original = artifact {
	directory: {
		"a.txt": 'a'
	}
}
let original_id = tg checkin --no-watch --no-tokens ($original | path join directory) | referent node
assert equal $id $original_id
let checkout = mktemp --directory | path join checkout
tg checkout $id --path $checkout
assert equal (open --raw ($checkout | path join a.txt)) 'a'
