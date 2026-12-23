"""The server fixture must find children without a controlling terminal on BSD and Linux."""
import os
import subprocess
import sys
import unittest

from lgserver import descendants, proc_info, wait_until


class TestProcessTree(unittest.TestCase):
    def test_detached_child_is_visible(self):
        child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(10)'], start_new_session=True)
        try:
            wait_until(lambda: child.pid in descendants(os.getpid()), 5, 'the detached child in ps')
            self.assertEqual(proc_info(child.pid)[0], os.getpid())
        finally:
            child.terminate()
            child.wait(timeout=5)


if __name__ == '__main__':
    unittest.main()
