use ../../util/test.nu *

# Rewriting a file and immediately checking it in with watching enabled always returns the new contents, with no sleeps.

let local = server spawn

for checkout_pointers in [true false] {
	let path = artifact {
		"a.txt": 'v0'
	}
	let flags = if $checkout_pointers {
		[--no-tokens --watch]
	} else {
		[--no-tokens --watch --no-checkout-pointers]
	}
	let cold_flags = if $checkout_pointers {
		[--no-tokens --no-watch]
	} else {
		[--no-tokens --no-watch --no-checkout-pointers]
	}

	let initial = tg checkin ...$flags $path | referent node
	assert equal (tg read $'($initial)?get=a.txt') 'v0'

	for i in 1..10 {
		let content = $"v($i)"
		$content | save --force ($path | path join a.txt)
		let watched = tg checkin ...$flags $path | referent node
		let cold = tg checkin ...$cold_flags $path | referent node
		assert equal $watched $cold $"iteration ($i) with checkout_pointers=($checkout_pointers) returned a stale artifact"
		assert equal (tg read $'($watched)?get=a.txt') $content
	}
}
