#!/usr/bin/env nu

const repository_path = path self '../'
const script_path = path self

# Build and install the CLI with a tg symlink, or with --unit, build the CLI and replace the executable of the server that a systemd unit runs.
def main [
	--bootstrap # Build with Cargo alone, instead of compiling the dependencies in sandboxes with the rustc proxy, which requires a running server.
	--dev # Use the dev profile instead of the release profile.
	--directory: path # The directory in which to install the CLI, which is ~/.tangram/bin by default.
	--unit: string # The systemd unit of a server. Replace the executable that the unit runs, with sudo, and restart the unit.
	--url: string # The URL of the unit's server, which is polled after the restart until the server is healthy. Without it, a successful restart of an active unit counts as healthy, which shows that the server is ready only if the unit's type is notify.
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

	# Replace the executable of the unit's server.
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

# Replace the executable that a systemd unit runs and restart the unit. If the restart fails or the new server is not healthy, put the previous executable back and restart the unit again. The replacement holds a lock on the executable's directory, so that two installs never share the backup of the previous executable or restore over each other.
def "main replace" [
	source_path: path # The new executable.
	unit: string # The systemd unit of the server.
	--url: string # The URL of the unit's server, which is polled after the restart until the server is healthy.
] {
	let target = unit_target $unit
	let unit = $target.unit
	let binary_path = $target.executable

	# Take the lock by running the replacement again under it, where it finds the unit's executable again and holds the lock of the directory of the executable that it replaces. Check the running server only with the lock held, because another install changes the executable before the unit restarts. Close the lock's descriptor in the replacement, so that no process that it starts keeps the lock.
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

	# Keep the previous executable under another name, and rename the new one into place, so that the running server keeps its executable until it restarts.
	let new_path = $"($binary_path).new"
	let previous_path = $"($binary_path).previous"
	^sudo install -m 755 $source_path $new_path
	^sudo ln -f $binary_path $previous_path
	^sudo mv -f $new_path $binary_path

	# Restart the unit and check the new server. Treat an error from any check as a failure, so that the previous executable is always restored.
	let failure = try {
		restart_unit $unit $binary_path $url
	} catch {|error|
		$"the check of the unit ($unit) after its restart failed, ($error.msg)"
	}
	if $failure == null {
		print -e $"installed ($binary_path) and restarted ($unit)"
		return
	}

	# Put the previous executable back and restart the unit again.
	^sudo mv -f $previous_path $binary_path
	let restart = ^sudo systemctl restart $unit | complete
	if $restart.exit_code != 0 {
		error make { msg: $"($failure), and after the previous executable was restored at ($binary_path), the unit ($unit) failed to restart" }
	}
	error make { msg: $"($failure), so the previous executable was restored at ($binary_path) and the unit ($unit) was restarted" }
}

# Restart a unit and check that it runs the new executable and that its server is healthy. Return null on success, or a description of the failure.
def restart_unit [unit: string, binary_path: path, url?: string] {
	if (^sudo systemctl restart $unit | complete).exit_code != 0 {
		return $"the unit ($unit) failed to restart"
	}
	if (^systemctl is-active --quiet $unit | complete).exit_code != 0 {
		return $"the unit ($unit) was not active after it restarted"
	}
	if not (unit_starts $unit $binary_path) {
		return $"the unit ($unit) did not run the file at ($binary_path) after it restarted"
	}
	if $url != null and not (healthy $binary_path $url) {
		return $"the server at ($url) did not become healthy"
	}
	null
}

# Find the one unit that a name refers to and the executable on the host that it runs. Refuse a pattern, because systemd restarts every unit that a pattern matches. Refuse a unit with its own root, because its executable's path is not a path on the host. Systemd reports the executable of each command apart from its arguments, so a path with spaces or a replaced first argument is not mistaken. Fail unless the executable is named tangram and its path is absolute, so that no other program is ever replaced and nothing is installed relative to the working directory. The path alone does not show which file the unit runs, because the unit can mount another file there or the words of an env command can be split wrongly, so the replacement also checks the running server with `unit_runs`.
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

	# When the unit starts the server through env, the executable is the first argument after env's options and assignments, which systemd reports only as words separated by spaces.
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

# Check that a unit is running and that the file at a path on the host is the one that its main process runs.
def unit_runs [unit: string, path: path] {
	let show = ^systemctl show $unit --property MainPID --value | complete
	let pid = $show.stdout | str trim
	if $show.exit_code != 0 or $pid == '0' or $pid == '' {
		return false
	}
	let running = ^sudo stat --dereference --format '%d:%i' $"/proc/($pid)/exe" | complete
	let installed = ^sudo stat --dereference --format '%d:%i' $path | complete
	$running.exit_code == 0 and $installed.exit_code == 0 and $running.stdout == $installed.stdout
}

# Poll a restarted unit until its main process runs the file at a path, because systemd can report a unit as active before its main process has executed the server.
def unit_starts [unit: string, path: path] {
	for _ in 0..50 {
		if (unit_runs $unit $path) {
			return true
		}
		sleep 200ms
	}
	false
}

# Poll the server at a URL until it is healthy, without starting one, for at most a minute. End a probe that is still running at the deadline, so that a server that accepts a connection and never answers does not hold up the restoration of the previous executable.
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
