use ../../util/test.nu *
use ../../util/release.nu

# Publishing refuses targets that were compiled from a commit other than the one that the release's tag points at, and publishes nothing.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}
let local = server spawn --name local
let state = release publisher
let path = release fixture
cd $path
let compiled = ^git rev-parse HEAD | str trim
let output = tg run .#release -- --stage compile --stage package --version 1.0.0 --target x86_64-linux-gnu | complete
success $output

# Commit a change, and move the tag to it with an annotated tag.
"\nedit\n" | save --append source.txt
^git -c user.name=test -c user.email=test@example.com -c commit.gpgsign=false commit -qam edit
^git -c user.name=test -c user.email=test@example.com -c tag.gpgsign=false tag -f -a -m v1.0.0 v1.0.0
let commit = ^git rev-parse HEAD | str trim
let output = tg run .#release -- --stage publish --version 1.0.0 --target x86_64-linux-gnu | complete
failure $output
assert ($output.stderr | str contains $'the GitHub tag v1.0.0 points at commit ($commit), so this run from ($compiled) cannot publish it')
assert (glob $'($state)/bucket/**/*' --no-dir | is-empty)
assert not ($state | path join github.json | path exists)
