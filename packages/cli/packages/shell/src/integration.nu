def --env __tg_shell_apply [output] {
	for line in ($output | lines) {
		let line = ($line | str trim)
		if ($line | is-empty) {
			continue
		}
		if ($line | str starts-with "load-env ") {
			let value = ($line | str replace -r '^load-env\s+' '' | from nuon)
			load-env $value
			continue
		}
		if ($line | str starts-with "hide-env ") {
			let name = ($line | str replace -r '^hide-env\s+' '')
			hide-env $name
			continue
		}
		print --stderr $"unsupported command: ($line)"
	}
}

def --env __tg_shell_eval [...argv] {
	let result = (^tangram ...$argv | complete)
	if not ($result.stderr | is-empty) {
		print --no-newline --raw --stderr $result.stderr
	}
	if $result.exit_code != 0 {
		error make { msg: "failed to update the environment" }
	}
	let output = $result.stdout
	if ($output | str length) == 0 {
		return
	}
	__tg_shell_apply $output
}

def __tg_shell_expand_reference [reference] {
	let parsed = ($reference | parse -r '^(?<path>[^#]+)(?:#(?<export>.*))?$')
	if ($parsed | is-empty) {
		return $reference
	}
	let parsed = ($parsed | first)
	if not ($parsed.path | str starts-with "~") {
		return $reference
	}
	let path = ($parsed.path | path expand)
	let export = ($parsed | get -o export)
	if $export == null {
		return $path
	}
	$"($path)#($export)"
}

def --env "tg environment activate" [reference?: string, --no-inherit, --protect] {
	mut args = []
	if $no_inherit { $args = ($args | append '--no-inherit') }
	if $protect { $args = ($args | append '--protect') }
	if $reference != null { $args = ($args | append (__tg_shell_expand_reference $reference)) }
	__tg_shell_eval environment activate '--shell' nu ...$args
}

def --env "tg environment deactivate" [reference?: string, --force] {
	mut args = []
	if $force { $args = ($args | append '--force') }
	if $reference != null { $args = ($args | append (__tg_shell_expand_reference $reference)) }
	__tg_shell_eval environment deactivate '--shell' nu ...$args
}

def --env "tg environment reload" [] {
	__tg_shell_eval environment reload '--shell' nu
}

alias "tg env activate" = tg environment activate
alias "tg env deactivate" = tg environment deactivate
alias "tg env reload" = tg environment reload
alias "tangram env activate" = tg environment activate
alias "tangram env deactivate" = tg environment deactivate
alias "tangram env reload" = tg environment reload
alias "tangram environment activate" = tg environment activate
alias "tangram environment deactivate" = tg environment deactivate
alias "tangram environment reload" = tg environment reload

def --env __tg_shell_update [] {
	__tg_shell_eval environment directory update nu
}

def --env __tg_shell_install_pwd_hook [] {
	let existing = ($env.config | get -o hooks env_change PWD | default [])
	let existing = if (($existing | describe) | str starts-with "record") {
		[$existing]
	} else {
		$existing
	}
	let existing = (
		$existing
			| each {|hook|
				if (($hook | describe) | str starts-with "closure") {
					{ code: $hook }
				} else if (($hook | describe) | str starts-with "record") {
					if (($hook | columns | any {|column| $column == "code"})) {
						$hook
					} else {
						null
					}
				} else {
					null
				}
		}
		| where {|hook| $hook != null }
	)
	if ($existing | any {|hook| ($hook | get -o name) == "tangram" }) {
		return
	}
	let hooks = $existing
	let hook = { name: tangram, code: {|before, after| __tg_shell_update } }
	$env.config = (
		$env.config
		| upsert hooks.env_change.PWD ($hooks | append $hook)
	)
}

__tg_shell_install_pwd_hook
