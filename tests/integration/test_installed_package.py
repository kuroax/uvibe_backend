import subprocess  # noqa: S404 - Launch the current interpreter for an isolated import check.
import sys
from pathlib import Path


def test_package_imports_from_outside_the_checkout(tmp_path: Path) -> None:
    result = subprocess.run(  # noqa: S603 - The executable and script are controlled by the test.
        [
            sys.executable,
            "-I",
            "-c",
            "from uvibe.bootstrap.api import create_app\n"
            "from uvibe.config import Settings\n"
            "print(create_app(Settings(environment='test', log_level='INFO')).title)",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=15,
        check=True,
    )

    assert result.stdout.strip() == "Uvibe Backend"
