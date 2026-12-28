use ../../util/remote_output.nu *

# Pass the cached wrapper output to a new process as an input.
read-remote-output pull --wrapper direct
