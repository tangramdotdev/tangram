"""Send terminal signals to a foreground run and check the child's acknowledgments."""

import os
import pty
import signal
import sys


def main():
    pid, fd = pty.fork()
    if pid == 0:
        os.execvp(sys.argv[1], sys.argv[1:])

    try:
        with os.fdopen(fd, "rb", buffering=0) as terminal:
            assert terminal.readline().strip() == b"ready"
            for key, name in [(b"\x1c", b"quit"), (b"\x03", b"interrupt")]:
                os.write(fd, key)
                line = terminal.readline().strip()
                assert line.endswith(name), line
            # A signal sent only to the CLI must still reach the child.
            os.kill(pid, signal.SIGTERM)
            assert terminal.readline().strip() == b"terminated"
            _, status = os.waitpid(pid, 0)
            pid = None
            assert os.waitstatus_to_exitcode(status) == 17
    finally:
        if pid is not None:
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.waitpid(pid, 0)


if __name__ == "__main__":
    main()
