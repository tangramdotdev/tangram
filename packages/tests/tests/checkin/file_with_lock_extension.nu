use ../../util/test.nu *

# Checking in a file with the lock extension in any case, whose lockfile path is the file itself on a case-insensitive file system, leaves the file unchanged, even when its contents are a lock.

let local = server spawn

for name in ['data.lock' 'data.LOCK'] {
	let path = artifact {
		$name: '{"nodes":[]}'
	}
	let file_path = $path | path join $name
	let contents = open --raw $file_path

	let output = tg checkin --no-tokens $file_path | complete
	success $output $'the checkin of ($name) should succeed'
	assert ($file_path | path exists) $'the checkin should not remove ($name)'
	assert equal (open --raw $file_path) $contents $'the checkin should leave ($name) unchanged'
}
