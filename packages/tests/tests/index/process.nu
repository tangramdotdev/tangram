use ../../util/test.nu *

# Indexing computes the expected process metadata locally and the metadata matches after pushing the process to a remote and indexing there.

let remote = server spawn --cloud --name remote
let local = server spawn --name local
tg remote put default $remote.url

let path = artifact {
	tangram.ts: r#'
		export default function () {}
	'#
}
let id = tg build --detach $path | referent node
tg wait $id

tg index

let metadata = tg process metadata $id | from json
let metadata = $metadata | update node.command_objects { reject size } | update subtree.command_objects { reject size }
snapshot --name local_metadata ($metadata | to json --indent 2) '
	{
	  "node": {
	    "command_objects": {
	      "count": 2,
	      "depth": 2,
	      "solvable": false,
	      "solved": true
	    },
	    "error_objects": {
	      "count": 0,
	      "depth": 0,
	      "size": 0,
	      "solvable": false,
	      "solved": true
	    },
	    "log_objects": {
	      "count": 0,
	      "depth": 0,
	      "size": 0,
	      "solvable": false,
	      "solved": true
	    },
	    "output_objects": {
	      "count": 0,
	      "depth": 0,
	      "size": 0,
	      "solvable": false,
	      "solved": true
	    }
	  },
	  "subtree": {
	    "command_objects": {
	      "count": 2,
	      "depth": 2,
	      "solvable": false,
	      "solved": true
	    },
	    "count": 1,
	    "depth": 1,
	    "error_objects": {
	      "count": 0,
	      "depth": 0,
	      "size": 0,
	      "solvable": false,
	      "solved": true
	    },
	    "log_objects": {
	      "count": 0,
	      "depth": 0,
	      "size": 0,
	      "solvable": false,
	      "solved": true
	    },
	    "output_objects": {
	      "count": 0,
	      "depth": 0,
	      "size": 0,
	      "solvable": false,
	      "solved": true
	    }
	  }
	}
'

tg push --process-command-objects $id

tg --url $remote.url index

let remote_metadata = tg --url $remote.url process metadata $id | from json
let remote_metadata = $remote_metadata | update node.command_objects { reject size } | update subtree.command_objects { reject size }
assert equal $remote_metadata $metadata
