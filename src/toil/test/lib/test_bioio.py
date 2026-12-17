from pathlib import Path
import subprocess
import sys
from textwrap import dedent


def test_bioio_get_temp_file_without_test_package(tmp_path: Path) -> None:
    """Keep the legacy temporary-file API independent of test setup."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            dedent(
                """
                import sys
                from pathlib import Path

                from toil.lib.bioio import getTempFile

                assert "toil.test" not in sys.modules, "bioio imported the test package"
                for directory in (None, sys.argv[1]):
                    path = Path(getTempFile(suffix=".test", rootDir=directory))
                    try:
                        assert path.is_file()
                        assert path.suffix == ".test"
                        if directory is not None:
                            assert path.parent == Path(directory)
                    finally:
                        path.unlink()
                """
            ),
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
