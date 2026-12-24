use ../../util/test.nu *

# The Nushell integration keeps a permanent shell active across temporary activations.

let local = server spawn
$env.XDG_STATE_HOME = $env.TMPDIR
let path = artifact {
	tangram.ts: '
		export const home = () => tg.file("#!/bin/sh\nexec env \"$@\" EDITOR=hx", { executable: true });
		export const project = () => tg.file("#!/bin/sh\nexec env \"$@\" EDITOR=vim", { executable: true });
	'
}
cd $path
tg shell integration nu | save integration.nu

let output = ^$nu.current-exe --no-config-file -c '
	source integration.nu
	tg shell activate --permanent ".#home"
	print $env.EDITOR
	tangram shell activate ".#project"
	print $env.EDITOR
	tg shell deactivate
	print $env.EDITOR
' | complete
success $output
snapshot $output.stdout '
	hx
	vim
	hx

'
