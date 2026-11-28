use ../../util/test.nu *
use ../../util/release.nu

# A run from a commit other than the one that the release's tag points at refuses to publish before it compiles anything.
let local = server spawn --name local
let state = release publisher
let path = release fixture
cd $path
let tagged = ^git rev-parse HEAD | str trim
"\nedit\n" | save --append source.txt
^git -c user.name=test -c user.email=test@example.com -c commit.gpgsign=false commit -qam edit
let commit = ^git rev-parse HEAD | str trim
let output = tg run .#release -- --version 1.0.0 --untested | complete
failure $output
assert ($output.stderr | str contains $'the GitHub tag v1.0.0 points at commit ($tagged), so this run from ($commit) cannot publish it')
assert not ('release' | path exists)
