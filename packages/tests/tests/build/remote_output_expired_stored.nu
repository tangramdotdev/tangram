use ../../util/remote_output.nu *

# Run the wrapper again with the remote process cached locally.
read-remote-output readStored --wrapper direct --store
