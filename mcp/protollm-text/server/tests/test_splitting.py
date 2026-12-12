import pytest

from protollm_text.splitting import split_text


def test_splits_with_original_protollm_and_repeats_identically():
    text = "Проверь давление насоса. Проверь фильтр и клапан. Запиши результат. " * 4
    first = split_text(text, "pump-note", 80)
    assert first == split_text(text, "pump-note", 80)
    assert len(first["chunks"]) > 1
    assert first["component"] == "ProtoLLM.RecursiveSplitter"
    assert first["protollm_version"] == "0.1.8"
    assert all(0 < len(c["text"]) <= 80 for c in first["chunks"])
    assert all(
        c["text"] in text and c["source_id"] == "pump-note" for c in first["chunks"]
    )
    assert len({c["id"] for c in first["chunks"]}) == len(first["chunks"])


@pytest.mark.parametrize(
    "change",
    [
        {"text": None},
        {"text": ""},
        {"text": " \n "},
        {"text": "a\x00b"},
        {"text": 7},
        {"text": "x" * 100001},
        {"source_id": None},
        {"source_id": ""},
        {"source_id": " "},
        {"source_id": "a\x00b"},
        {"source_id": "x" * 129},
        {"chunk_size": None},
        {"chunk_size": 0},
        {"chunk_size": -1},
        {"chunk_size": 63},
        {"chunk_size": 8193},
        {"chunk_size": True},
        {"chunk_size": "80"},
    ],
)
def test_rejects_invalid_inputs(change):
    arguments = {"text": "Текст", "source_id": "source", "chunk_size": 80}
    arguments.update(change)
    with pytest.raises(ValueError):
        split_text(**arguments)


@pytest.mark.parametrize("size", [64, 80, 8192])
def test_accepts_boundaries_and_long_unbroken_unicode(size):
    result = split_text("я" * 100000, "и" * 128, size)
    assert "".join(c["text"] for c in result["chunks"]) == "я" * 100000
    assert all(len(c["text"]) <= size for c in result["chunks"])


def test_preserves_short_text():
    assert split_text("Текст", "source", 64)["chunks"] == [
        {"id": "source:0", "source_id": "source", "text": "Текст"}
    ]
