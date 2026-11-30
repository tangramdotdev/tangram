import pathlib
import socket
import struct
import subprocess
import sys
import threading


# Create the configuration socket, which becomes the launcher's standard input.
contents = pathlib.Path(sys.argv[2]).read_bytes()
input = sys.stdin.buffer.read()
host, guest = socket.socketpair()
errors = []


def write_config():
    try:
        # Send the length of the configuration, the configuration, and the workload's standard input after it.
        host.sendall(struct.pack('<Q', len(contents)))
        host.sendall(contents)
        host.sendall(input)

        # Wait for the acknowledgment, and then close the writing half so that the workload reads to the end of its input.
        acknowledgment = host.recv(1)
        assert acknowledgment == b'\0', acknowledgment
        host.shutdown(socket.SHUT_WR)
    except (AssertionError, OSError) as error:
        errors.append(error)


# Start the writer and launcher.
thread = threading.Thread(target=write_config)
thread.start()
try:
    process = subprocess.Popen([sys.argv[1], 'sandbox', 'run'], stdin=guest)
finally:
    guest.close()

# Wait for the launcher and verify the writer completed.
status = process.wait(timeout=30)
thread.join(timeout=5)
host.close()
assert not thread.is_alive(), 'the configuration writer did not complete'
assert not errors, errors
sys.exit(status)
