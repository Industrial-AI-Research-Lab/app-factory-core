from functools import lru_cache
from importlib.metadata import distribution
from importlib.util import module_from_spec, spec_from_file_location

from protollm_text.schema import SplitRequest


@lru_cache(maxsize=1)
def splitter_class():
    package = distribution("protollm")
    if package.version != "0.1.8":
        raise RuntimeError("Unsupported ProtoLLM version")
    path = package.locate_file(
        "protollm/raw_data_processing/docs_transformers/recursive_splitter.py"
    )
    # ProtoLLM's package __init__ uses broken absolute imports; load its installed module directly.
    spec = spec_from_file_location("protollm_recursive_splitter", path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.RecursiveSplitter


def split_text(text, source_id, chunk_size):
    request = SplitRequest(text=text, source_id=source_id, chunk_size=chunk_size)
    parts = splitter_class()(chunk_size=request.chunk_size).split_text(request.text)
    return {
        "chunks": [
            {"id": f"{source_id}:{index}", "source_id": source_id, "text": part}
            for index, part in enumerate(parts)
        ],
        "component": "ProtoLLM.RecursiveSplitter",
        "protollm_version": distribution("protollm").version,
    }
