use ../../util/test.nu *

# A server removes a socket in its directory that its socket lock does not record, such as one that an earlier version left behind, and a client reaches the server through its socket.

# Leave a socket that no process listens on in the server's directory.
let directory = mktemp --directory
python3 -c 'import socket, sys; socket.socket(socket.AF_UNIX).bind(sys.argv[1])' ($directory | path join 'socket')

# Start the server in the directory, and reach it through its socket.
server spawn --directory $directory | ignore
let output = tg health | complete
success $output 'a client should reach the server through its socket'
