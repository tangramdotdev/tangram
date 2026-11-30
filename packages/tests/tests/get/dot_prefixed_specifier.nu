use ../../util/test.nu *

# Dot-prefixed specifiers resolve as specifiers, while explicit ./ paths resolve as local paths.

let local = server spawn

let file = tg put --no-tokens 'tg.file("member")' | referent node
tg tag put --create-ancestors .team/member $file

let tag = tg get .team/member | from json
assert equal $tag.specifier '.team/member'
assert equal $tag.target.id $file

let group = tg get .team | from json
assert equal $group.specifier '.team'

let output = tg get .localized | complete
failure $output
assert ($output.stderr | str contains 'failed to get the reference') $output.stderr
assert not ($output.stderr | str contains 'canonicalize') $output.stderr

let output = tg get '.foo+bar' | complete
failure $output
assert ($output.stderr | str contains 'failed to parse the reference node') $output.stderr

let dir = artifact {
	.team: 'local file',
}
let output = do --env { cd $dir; tg get ./.team | complete }
success $output
let local_file = do --env { cd $dir; tg checkin --no-tokens ./.team | referent node }
assert equal (tg read $local_file) 'local file'
assert equal (do --env { cd $dir; tg get --no-tokens ./.team | str trim }) (tg get --no-tokens $local_file | str trim)
