from importlib.metadata import version

import prima_cell_kg


def test_installed_package() -> None:
    assert prima_cell_kg.__name__ == "prima_cell_kg"
    assert version("prima-cell-kg")
