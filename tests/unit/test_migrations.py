from pathlib import Path

import pytest

from hospitalflow.migrations import apply_migrations


@pytest.mark.parametrize(
    ("directory_exists", "expected_exception"),
    [(True, RuntimeError), (False, FileNotFoundError)],
)
def test_apply_migrations_fails_when_migrations_are_missing(
    tmp_path: Path, directory_exists: bool, expected_exception: type[Exception]
) -> None:
    migrations_dir = tmp_path / "migrations"
    if directory_exists:
        migrations_dir.mkdir()

    with pytest.raises(expected_exception):
        apply_migrations(object(), migrations_dir=migrations_dir)
