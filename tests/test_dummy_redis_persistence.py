import datetime
import inspect
import json

import numpy as np
import pandas as pd

from keepvariable.keepvariable_core import KeepVariableDummyRedisServer


def test_persist_strings_and_special_characters(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    writer = KeepVariableDummyRedisServer()
    writer.set("test", "abc123")
    writer.set("empty", "")
    writer.set("quoted", 'hello "world"\nline2\\path')
    writer.set("unicode", "你好🚀")
    writer.set("app:screenshot:1", 'raw"base64\nvalue')

    raw_file = tmp_path / "kv_storage.json"
    parsed = json.loads(raw_file.read_text(encoding="utf-8"))
    assert parsed["test"] == "abc123"
    assert parsed["empty"] == ""
    assert parsed["quoted"] == 'hello "world"\nline2\\path'
    assert parsed["unicode"] == "你好🚀"
    assert parsed["app:screenshot:1"] == 'raw"base64\nvalue'

    reader = KeepVariableDummyRedisServer()
    assert reader.get("test") == "abc123"
    assert reader.get("empty") == ""
    assert reader.get("quoted") == 'hello "world"\nline2\\path'
    assert reader.get("unicode") == "你好🚀"
    assert reader.get("app:screenshot:1") == 'raw"base64\nvalue'


def test_persist_supported_types_across_instances(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    df = pd.DataFrame([[1, 2, 3, 4], [4, 5, 6, 7]], columns=["a", "b", "c", "d"])
    df.attrs["source"] = "unit_test"
    arr = df.values
    dt = datetime.datetime(year=2023, month=4, day=15, hour=14, minute=35, second=12)

    def sample_func():
        return "hello"

    class SampleClass:
        def __init__(self, x: int = 1):
            self.x = x

    func_code = "".join(inspect.getsourcelines(sample_func)[0])
    class_code = "".join(inspect.getsourcelines(SampleClass)[0])

    writer = KeepVariableDummyRedisServer()
    writer.set("int_val", 42)
    writer.set("float_val", 3.5)
    writer.set("bool_true", True)
    writer.set("bool_false", False)
    writer.set("list_val", [1, "two", {"three": 3}])
    writer.set("dict_val", {"a": 1, "nested": [True, None]})
    writer.set("none_val", None)
    writer.set("df_val", df)
    writer.set("arr_val", arr)
    writer.set("dt_val", dt)
    writer.set("func_val", sample_func, {"code": func_code})
    writer.set("class_val", SampleClass, {"code": class_code})

    reader = KeepVariableDummyRedisServer()
    assert reader.get("int_val") == 42
    assert reader.get("float_val") == 3.5
    assert reader.get("bool_true") is True
    assert reader.get("bool_false") is False
    assert reader.get("list_val") == [1, "two", {"three": 3}]
    assert reader.get("dict_val") == {"a": 1, "nested": [True, None]}
    assert reader.get("none_val") is None

    loaded_df = reader.get("df_val")
    pd.testing.assert_frame_equal(loaded_df, df)
    assert loaded_df.attrs == {"source": "unit_test"}

    loaded_arr = reader.get("arr_val")
    assert isinstance(loaded_arr, np.ndarray)
    np.testing.assert_array_equal(loaded_arr, arr)

    assert reader.get("dt_val") == dt
    assert reader.get("func_val") == func_code
    assert reader.get("class_val") == class_code


def test_set_returns_exact_key_and_missing_key_returns_none(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    server = KeepVariableDummyRedisServer()
    first = server.set("first", "alpha")
    server.set("second", "beta")
    updated = server.set("first", "gamma")

    assert first == {"first": "alpha"}
    assert updated == {"first": "gamma"}
    assert server.get("missing") is None

    reader = KeepVariableDummyRedisServer()
    assert reader.get("first") == "gamma"
    assert reader.get("second") == "beta"
    assert reader.get("missing") is None


def test_multi_instance_sync_does_not_clobber_keys(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    s1 = KeepVariableDummyRedisServer()
    s2 = KeepVariableDummyRedisServer()

    s1.set("from_s1", "one")
    s2.set("from_s2", "two")

    assert s1.get("from_s2") == "two"
    assert s2.get("from_s1") == "one"

    s3 = KeepVariableDummyRedisServer()
    assert s3.get("from_s1") == "one"
    assert s3.get("from_s2") == "two"


def test_delete_persists_and_counts_empty_string(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    s1 = KeepVariableDummyRedisServer()
    s1.set("keep", "yes")
    s1.set("empty", "")
    s1.set("gone", "bye")

    assert s1.delete("empty", "gone", "nonexistent") == 2

    s2 = KeepVariableDummyRedisServer()
    assert s2.get("empty") is None
    assert s2.get("gone") is None
    assert s2.get("keep") == "yes"


def test_scan_query_json_mset_and_array_ops_across_instances(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    s1 = KeepVariableDummyRedisServer()
    s1.set("jobs:1", {"status": "QUEUED", "order": 2, "items": ["a"]})
    s1.set("jobs:2", {"status": "COMPLETED", "order": 1, "items": ["x", "y"]})
    s1.set("jobs:index", {"meta": True})

    s2 = KeepVariableDummyRedisServer()
    assert sorted(s2.scan("jobs:*")) == ["jobs:1", "jobs:2", "jobs:index"]

    results = s2.query(
        entity_key="jobs",
        tag_params={"status": ("QUEUED", "COMPLETED")},
        field_to_sort_by="order",
        asc=True,
    )
    assert list(results.keys()) == ["jobs:2", "jobs:1"]

    s2.json_mset("jobs:1", {"$.status": "COMPLETED"})
    assert s1.get("jobs:1")["status"] == "COMPLETED"

    assert s2.arrlen("jobs:1", "$.items") == 1
    assert s2.arrappend("jobs:1", "$.items", ["b", "c"]) == 3
    assert s1.get("jobs:1")["items"] == ["a", "b", "c"]


def test_corrupt_and_empty_storage_file_handled_gracefully(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    storage_file = tmp_path / "kv_storage.json"

    storage_file.write_text("", encoding="utf-8")
    server = KeepVariableDummyRedisServer()
    assert server.get("any") is None

    storage_file.write_text("{not valid json", encoding="utf-8")
    server2 = KeepVariableDummyRedisServer()
    captured = capsys.readouterr()
    assert "json loading failed" in captured.out
    assert server2.get("any") is None
    server2.set("recovered", "ok")
    assert KeepVariableDummyRedisServer().get("recovered") == "ok"


def test_custom_storage_file_path(tmp_path):
    custom_path = tmp_path / "custom_kv.json"
    writer = KeepVariableDummyRedisServer(storage_file=str(custom_path))
    writer.set("k", "v")
    assert custom_path.is_file()

    reader = KeepVariableDummyRedisServer(storage_file=str(custom_path))
    assert reader.get("k") == "v"
