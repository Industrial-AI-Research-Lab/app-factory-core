import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
SAMPLES = sorted((ROOT / "mcp" / "shared_code" / "samples").rglob("normative-catalog*.json"))


def _load_submodule(package_name: str, package_dir: Path, module_name: str):
    full_name = f"{package_name}.{module_name}"
    if full_name in sys.modules:
        return sys.modules[full_name]
    if package_name not in sys.modules:
        pkg = types.ModuleType(package_name)
        pkg.__path__ = [str(package_dir)]
        sys.modules[package_name] = pkg
    spec = importlib.util.spec_from_file_location(full_name, package_dir / f"{module_name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[full_name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("sample", SAMPLES, ids=lambda path: path.relative_to(ROOT).as_posix())
def test_every_sample_normative_catalog_is_valid_for_both_services(sample):
    planning_mod = _load_submodule(
        "planning_adapter", ROOT / "mcp" / "planning" / "server" / "src" / "planning_adapter", "normative_catalog"
    )
    semantic_mod = _load_submodule(
        "semantic_mapping_adapter",
        ROOT / "mcp" / "semantic-mapping" / "server" / "src" / "semantic_mapping_adapter",
        "reference_catalog",
    )

    planning = planning_mod.NormativeCatalog.model_validate(json.loads(sample.read_text(encoding="utf-8")))
    semantic = semantic_mod.load_reference_catalog(str(sample))

    assert planning.works
    assert (planning.catalog_id, planning.version) == (semantic.catalog_id, semantic.version)
    assert [work.work_id for work in planning.works] == [work.code for work in semantic.works]
    assert [work.unit.strip() for work in planning.works] == [work.measurement for work in semantic.works]
