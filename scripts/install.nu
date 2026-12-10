#!/usr/bin/env nu

const repository_path = path self '../'
const script_path = path self

# Build and install the CLI or update a running systemd unit.
def main [
	--bootstrap # Build with Cargo alone, instead of compiling the dependencies in sandboxes with the rustc proxy, which requires a running server.
	--dev # Use the dev profile instead of the release profile.
	--directory: path # The directory in which to install the CLI, which is ~/.tangram/bin by default.
	--unit: string # Replace the running unit's executable with sudo and restart the unit.
	--url: string # Also require the restarted server to answer a health check at this URL.
] {
	if $directory != null and $unit != null {
		error make { msg: '--directory and --unit cannot be passed together' }
	}
	if $url != null and $unit == null {
		error make { msg: '--url requires --unit' }
	}

	# Build the CLI.
	cd $repository_path
	let profile = if $dev { 'debug' } else { 'release' }
	let profile_args = if $dev { ['--profile', 'dev'] } else { ['--release'] }
	let commit = python3 scripts/version.py | str trim
	let build_args = ['build', '--all-features', ...$profile_args, '--package', 'tangram_cli', '--bin', 'tangram']
	with-env { TANGRAM_CLI_COMMIT_HASH: $commit } {
		if $bootstrap {
			cargo ...$build_args
		} else {
			tg run --build ./build.tg.ts#run -- ...$build_args
		}
	}
	let target_path = cargo metadata --format-version 1 --no-deps | from json | get target_directory
	let source_path = $target_path | path join $profile tangram

	if $unit != null {
		main replace $source_path $unit --url $url
		return
	}

	# Install the binary and the symlink.
	let directory = $directory | default '~/.tangram/bin' | path expand
	let binary_path = $directory | path join tangram
	let link_path = $directory | path join tg
	for path in [$binary_path $link_path] {
		if ($path | path type) == dir {
			error make { msg: $"the install destination is a directory: ($path)" }
		}
	}
	mkdir $directory
	^install -m 755 $source_path $binary_path
	^ln -sfn tangram $link_path

	let symbol = if (is-terminal --stderr) and ($env.NO_COLOR? == null) {
		$"(ansi green)✓(ansi reset)"
	} else {
		'✓'
	}
	print -e $"($symbol) installed ($binary_path)"
	print -e $"($symbol) linked ($link_path) -> tangram"
}

# Replace a unit's executable and restore it if the restart or health check fails.
def "main replace" [
	source_path: path # The new executable.
	unit: string # The systemd unit of the server.
	--url: string # The URL to probe after the restart.
] {
	let target = unit_target $unit
	let unit = $target.unit
	let binary_path = $target.executable

	# Verify the running executable under the lock because another install may have replaced it and still be restarting the unit.
	let directory = $binary_path | path dirname
	if $env.TANGRAM_INSTALL_LOCK? != $directory {
		let url_args = if $url != null { ['--url', $url] } else { [] }
		with-env { TANGRAM_INSTALL_LOCK: $directory } {
			^flock --close $directory $nu.current-exe $script_path replace ($source_path | path expand) $unit ...$url_args
		}
		return
	}
	if not (unit_runs $unit $binary_path) {
		error make { msg: $"the unit ($unit) must be running the file at ($binary_path), so that the file that it runs is known to be the one that is replaced" }
	}

	# Keep the previous executable for rollback and rename the new one into place.
	let new_path = $"($binary_path).new"
	let previous_path = $"($binary_path).previous"
	^sudo install -m 755 $source_path $new_path
	^sudo ln -f $binary_path $previous_path
	^sudo mv -f $new_path $binary_path

	try {
		restart_unit $unit $binary_path $url
	} catch {|error|
		^sudo mv -f $previous_path $binary_path
		if (^sudo systemctl restart $unit | complete).exit_code != 0 {
			error make { msg: $"($error.msg), and after the previous executable was restored at ($binary_path), the unit ($unit) failed to restart" }
		}
		error make { msg: $"($error.msg), so the previous executable was restored at ($binary_path) and the unit ($unit) was restarted" }
	}
	print -e $"installed ($binary_path) and restarted ($unit)"
}

def restart_unit [unit: string, binary_path: path, url?: string] {
	if (^sudo systemctl restart $unit | complete).exit_code != 0 {
		error make { msg: $"the unit ($unit) failed to restart" }
	}
	if (^systemctl is-active --quiet $unit | complete).exit_code != 0 {
		error make { msg: $"the unit ($unit) was not active after it restarted" }
	}
	if not (unit_starts $unit $binary_path) {
		error make { msg: $"the unit ($unit) did not run the file at ($binary_path) after it restarted" }
	}
	if $url != null and not (healthy $binary_path $url) {
		error make { msg: $"the server at ($url) did not become healthy" }
	}
}

# Use the path named by ExecStart because multiple paths can refer to the running executable.
def unit_target [name: string] {
	if $name =~ '[*?\[]' {
		error make { msg: $"the unit must be named literally, not with a pattern: ($name)" }
	}
	let properties = ^systemctl show $name --property Id,LoadState,ExecStart,RootDirectory,RootImage | lines | parse --regex '^(?<key>[A-Za-z]+)=(?<value>.*)$'
	let property = {|key| $properties | where key == $key | get value }
	let units = do $property Id
	if ($units | length) != 1 or (do $property LoadState) != ['loaded'] {
		error make { msg: $"failed to find one loaded unit named ($name)" }
	}
	let unit = $units | first
	for key in [RootDirectory RootImage] {
		let value = do $property $key | first
		if $value != '' {
			error make { msg: $"the unit ($unit) runs in its own root, ($value), so its executable is not a file on the host" }
		}
	}
	let commands = do $property ExecStart | parse --regex 'path=(?<path>.*?) ; argv\[\]=(?<argv>.*?) ; ignore_errors='
	if ($commands | length) != 1 {
		error make { msg: $"failed to find the one command that the unit ($unit) runs" }
	}
	let command = $commands | first

	# Skip the env wrapper's options and assignments.
	let executable = if ($command.path | path basename) == 'env' {
		let words = $command.argv | str trim | split row --regex '\s+' | skip 1 | skip while {|word| ($word | str starts-with '-') or ($word | str contains '=') }
		if ($words | is-empty) { '' } else { $words | first }
	} else {
		$command.path
	}
	if ($executable | path basename) != 'tangram' {
		error make { msg: $"the unit ($unit) does not run an executable named tangram" }
	}
	if not ($executable | str starts-with '/') {
		error make { msg: $"the unit ($unit) does not name its executable with an absolute path: ($executable)" }
	}
	{ executable: $executable, unit: $unit }
}

def unit_runs [unit: string, path: path] {
	let show = ^systemctl show $unit --property MainPID --value | complete
	let pid = $show.stdout | str trim
	if $show.exit_code != 0 or $pid == '0' or $pid == '' {
		return false
	}
	(^sudo test $"/proc/($pid)/exe" -ef $path | complete).exit_code == 0
}

# Wait for the server executable because systemd can report the unit active before exec.
def unit_starts [unit: string, path: path] {
	for _ in 0..50 {
		if (unit_runs $unit $path) {
			return true
		}
		sleep 200ms
	}
	false
}

# Give all probes one deadline so a stalled probe cannot hold up rollback.
def healthy [binary_path: path, url: string] {
	let deadline = (date now) + 60sec
	loop {
		let remaining = (($deadline - (date now)) / 1sec) | math ceil
		if $remaining <= 0 {
			return false
		}
		let probe = ^timeout --kill-after 2 $"($remaining)s" $binary_path --no-start --url $url health | complete
		if $probe.exit_code == 0 {
			return true
		}
		sleep 1sec
	}
}
