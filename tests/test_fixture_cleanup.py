import errno
from unittest.mock import patch

import pytest
from fixture_cleanup import remove_test_tree


def test_normal_and_already_removed_sandboxes_skip_gc(tmp_path):
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    with patch("fixture_cleanup.gc.collect") as collect:
        remove_test_tree(sandbox)
        assert not sandbox.exists()
        remove_test_tree(sandbox)
        collect.assert_not_called()


def test_locked_sandbox_retries_with_one_collection(tmp_path):
    locked = PermissionError(errno.EACCES, "open handle")
    with (
        patch("fixture_cleanup.shutil.rmtree", side_effect=[locked, locked, None]) as remove,
        patch("fixture_cleanup.gc.collect") as collect,
        patch("fixture_cleanup.time.sleep"),
    ):
        remove_test_tree(tmp_path)
        assert remove.call_count == 3
        collect.assert_called_once_with()


@pytest.mark.parametrize(("error", "attempts"), [(errno.EBUSY, 3), (errno.EIO, 1)])
def test_sandbox_cleanup_never_hides_errors(tmp_path, error, attempts):
    with (
        patch("fixture_cleanup.shutil.rmtree", side_effect=OSError(error, "remove failed")) as remove,
        patch("fixture_cleanup.gc.collect") as collect,
        patch("fixture_cleanup.time.sleep"),
        pytest.raises(OSError, match="remove failed"),
    ):
        remove_test_tree(tmp_path)
    assert remove.call_count == attempts
    assert collect.call_count == int(attempts > 1)
