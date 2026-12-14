use ../../util/test.nu *

# Documenting a package with a default export produces documentation JSON that matches the snapshot.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default function () { return "Hello, World!"; }
	'
}

# Document.
let output = do { cd $path; tg document } | complete
success $output

let json = $output.stdout | from json
snapshot --normalize ($json | to json --indent 2)

# Preserve the full document for every supported format.
assert equal (do { cd $path; tg document --json } | from json) $json
let indented = do { cd $path; tg document --print=json --indent }
assert ($indented | str contains (char newline))
assert equal ($indented | from json) $json
failure (tg document --table $path | complete)
failure (tg document --print=table $path | complete)
