import pytest

from prima_cell_kg.authority import batch_bound, model_bound, slurm_bound


def test_conservative_bounds() -> None:
    assert slurm_bound(cpus=8, gpus=2, seconds=3600) == (28800, 7200)
    assert batch_bound(seconds=5, micros_per_second=3, fixed_micros=2, tries=3) == (
        51,
        0,
    )
    assert model_bound(100, 30, 20) == (150, 0)


def test_missing_or_unbounded() -> None:
    with pytest.raises(ValueError):
        slurm_bound(cpus=1, gpus=-1, seconds=10)
    with pytest.raises(ValueError):
        batch_bound(seconds=0, micros_per_second=1, fixed_micros=0, tries=1)
    with pytest.raises(ValueError):
        model_bound()
    with pytest.raises(ValueError):
        model_bound(15, 0)
