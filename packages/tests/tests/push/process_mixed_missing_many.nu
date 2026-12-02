use ../../util/test.nu *
use ../../util/command.nu

# Recursively pushing a process with many child processes whose command inputs, outputs, blobs, and child processes are split between the local and remote servers completes and yields matching metadata, under both eager and lazy push.

def test [...args] {
	# Create a remote server.
	let remote = server spawn --cloud --name remote

	# Create a local server.
	let local = server spawn --name local

	# Create a source server.
	let local_source = server spawn --name local-source

	# Configure destinations for copying complete log blobs.
	tg --url $local_source.url remote put fixture-local $local.url

	# Create a module that spawns multiple child processes.
	let path = artifact {
		tangram.ts: '
			export default async function () {
				console.log("root process");
				const results = [];
				for (let i = 0; i < 4; i++) {
					const result = await tg.build(makeFile, i);
					results.push(result);
				}
				return tg.directory(Object.fromEntries(results.map((r, i) => [`file_${i}`, r])));
			}

			export function makeFile(i: number) {
				console.log(`child process ${i}`);
				return tg.file(`Content for file number ${i}. This is some text.`);
			}
		'
	}

	# Build the module.
	let process_id = tg --url $local_source.url build --no-tokens --detach $path | referent node

	# Wait for the process to finish.
	tg --url $local_source.url wait $process_id
	tg --url $local_source.url index

	# Get the process data.
	let process_data = tg --url $local_source.url get $process_id | from json
	let main_module_id = (command module-input $process_data.command)
	let main_output_id = $process_data.output.node.value
	let children = $process_data.children
	tg --url $local_source.url index

	# Put the main process to the local server.
	tg --url $local_source.url get $process_id | tg --url $local.url put --no-tokens --id $process_id | referent node

	# Put the main module to the local server.
	tg --url $local_source.url get --bytes $main_module_id | tg --url $local.url put --no-tokens --bytes --kind fil | referent node

	# Get all the main module's descendants recursively and put to local.
	mut main_cmd_descendants = []
	mut to_visit = [$main_module_id]
	while ($to_visit | length) > 0 {
		let current = $to_visit | first
		$to_visit = ($to_visit | skip 1)
		let cmd_children = tg --url $local_source.url object children $current | from json
		for child in $cmd_children {
			if $child not-in $main_cmd_descendants {
				$main_cmd_descendants = ($main_cmd_descendants | append $child)
				$to_visit = ($to_visit | append $child)
			}
		}
	}
	for child_id in $main_cmd_descendants {
		let kind = $child_id | str substring 0..<3
		tg --url $local_source.url get --bytes $child_id | tg --url $local.url put --no-tokens --bytes --kind $kind | referent node
	}

	# Put the log to the local server.
	let log_id = tg --url $local_source.url get $process_id | from json | get log
	tg --url $local_source.url push $log_id --remote=fixture-local --no-tokens

	# Put the main output to the local server.
	tg --url $local_source.url get --bytes $main_output_id | tg --url $local.url put --no-tokens --bytes --kind dir | referent node

	# Get all file children from the output directory.
	let output_files = tg --url $local_source.url object children $main_output_id | from json

	# Put output files to the local server.
	for fil_id in $output_files {
		tg --url $local_source.url get --bytes $fil_id | tg --url $local.url put --no-tokens --bytes --kind fil | referent node
	}

	# Get blobs from the output files.
	let output_blobs = $output_files | each { |fil_id|
		tg --url $local_source.url object children $fil_id | from json
	} | flatten | uniq

	# Put half of the output blobs to local, half to remote (leaf missing).
	let blob_count = $output_blobs | length
	let half_blobs = ($blob_count / 2 | math floor)
	for i in 0..<$blob_count {
		let blb_id = $output_blobs | get $i
		if $i < $half_blobs {
			tg --url $local_source.url get --bytes $blb_id | tg --url $local.url put --no-tokens --bytes --kind blob | referent node
		} else {
			tg --url $local_source.url get --bytes $blb_id | tg --url $remote.url put --no-tokens --bytes --kind blob | referent node
		}
	}

	# Process child processes - put some command inputs on remote (intermediate missing), some outputs on remote (leaf missing).
	let child_count = $children | length
	for i in 0..<$child_count {
		let child = $children | get $i
		let child_id = $child.process | split row '?' | first
		let child_data = tg --url $local_source.url get $child_id | from json
		let child_module_id = (command module-input $child_data.command)
		let child_output_id = $child_data.output.node.value
		let child_log_id = $child_data.log

		# Put the child's log to the local server.
		tg --url $local_source.url push $child_log_id --remote=fixture-local --no-tokens

		# Put some child processes to local, some to remote (process root missing).
		if ($i mod 4) == 0 {
			# Put to remote only (root missing locally).
			tg --url $local_source.url get $child_id | tg --url $remote.url put --no-tokens --id $child_id | referent node
		} else {
			# Put to local.
			tg --url $local_source.url get $child_id | tg --url $local.url put --no-tokens --id $child_id | referent node
		}

		# Get all the child module's descendants recursively.
		mut child_cmd_descendants = []
		mut child_to_visit = [$child_module_id]
		while ($child_to_visit | length) > 0 {
			let current = $child_to_visit | first
			$child_to_visit = ($child_to_visit | skip 1)
			let cmd_children = tg --url $local_source.url object children $current | from json
			for child in $cmd_children {
				if $child not-in $child_cmd_descendants {
					$child_cmd_descendants = ($child_cmd_descendants | append $child)
					$child_to_visit = ($child_to_visit | append $child)
				}
			}
		}

		# Alternate between missing command inputs and missing outputs.
		if ($i mod 3) == 0 {
			# Put module to remote (intermediate missing), output to local.
			tg --url $local_source.url get --bytes $child_module_id | tg --url $remote.url put --no-tokens --bytes --kind fil | referent node
			for desc_id in $child_cmd_descendants {
				let kind = $desc_id | str substring 0..<3
				tg --url $local_source.url get --bytes $desc_id | tg --url $remote.url put --no-tokens --bytes --kind $kind | referent node
			}
			tg --url $local_source.url get --bytes $child_output_id | tg --url $local.url put --no-tokens --bytes --kind fil | referent node

			# Put the blob for this output to local.
			let child_blob_ids = tg --url $local_source.url object children $child_output_id | from json
			for blb_id in $child_blob_ids {
				tg --url $local_source.url get --bytes $blb_id | tg --url $local.url put --no-tokens --bytes --kind blob | referent node
			}
		} else if ($i mod 3) == 1 {
			# Put module to local, output to remote (leaf missing).
			tg --url $local_source.url get --bytes $child_module_id | tg --url $local.url put --no-tokens --bytes --kind fil | referent node
			for desc_id in $child_cmd_descendants {
				let kind = $desc_id | str substring 0..<3
				tg --url $local_source.url get --bytes $desc_id | tg --url $local.url put --no-tokens --bytes --kind $kind | referent node
			}
			tg --url $local_source.url get --bytes $child_output_id | tg --url $remote.url put --no-tokens --bytes --kind fil | referent node

			# Put the blob for this output to remote.
			let child_blob_ids = tg --url $local_source.url object children $child_output_id | from json
			for blb_id in $child_blob_ids {
				tg --url $local_source.url get --bytes $blb_id | tg --url $remote.url put --no-tokens --bytes --kind blob | referent node
			}
		} else {
			# Put both command and output to local.
			tg --url $local_source.url get --bytes $child_module_id | tg --url $local.url put --no-tokens --bytes --kind fil | referent node
			for desc_id in $child_cmd_descendants {
				let kind = $desc_id | str substring 0..<3
				tg --url $local_source.url get --bytes $desc_id | tg --url $local.url put --no-tokens --bytes --kind $kind | referent node
			}
			tg --url $local_source.url get --bytes $child_output_id | tg --url $local.url put --no-tokens --bytes --kind fil | referent node

			# Put the blob for this output to local.
			let child_blob_ids = tg --url $local_source.url object children $child_output_id | from json
			for blb_id in $child_blob_ids {
				tg --url $local_source.url get --bytes $blb_id | tg --url $local.url put --no-tokens --bytes --kind blob | referent node
			}
		}
	}

	# Index.
	tg --url $local.url index
	tg --url $remote.url index

	# Add the remote to the local server.
	tg --url $local.url remote put default $remote.url

	# Push the process with recursive and command inputs flags.
	tg --url $local.url push $process_id ...$args --process-children --process-command-objects --process-log-objects

	# Index on both servers.
	tg --url $local_source.url index
	tg --url $remote.url index

	# Confirm metadata matches.
	let source_metadata = tg --url $local_source.url process metadata $process_id --pretty
	let remote_metadata = tg --url $remote.url process metadata $process_id --pretty
	assert equal $source_metadata $remote_metadata
}

test "--eager"
test "--lazy"
