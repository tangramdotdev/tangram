use ../../util/test.nu *

# A checkin with checkout pointers fails if a file is modified after it is hashed and before it is copied to its checkout.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
}

let path = artifact {
	directory: {
		"a.txt": 'a'
	}
}
let directory = $path | path join directory

# Hold a checkin after it hashes the file, modify the file, and let the checkin copy it.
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
failure $output "the checkin of a file that is modified during the checkin should fail"
assert ($output.stderr | str contains 'the file was modified during the checkin')

# A checkin of the modified file succeeds.
let output = tg checkin --no-watch --no-tokens $directory | complete
success $output "the checkin of the modified file should succeed"
