from scm.config import load_yaml


def test_env_interpolation_with_default(tmp_path, monkeypatch):
    monkeypatch.delenv("X_EP", raising=False)
    p = tmp_path / "c.yaml"
    p.write_text("ep: ${X_EP:-http://localhost:9000}\n")
    assert load_yaml(p) == {"ep": "http://localhost:9000"}
    monkeypatch.setenv("X_EP", "http://m:9000")
    assert load_yaml(p)["ep"] == "http://m:9000"


def test_nested_and_list_values_interpolated(tmp_path, monkeypatch):
    monkeypatch.setenv("X_A", "1")
    p = tmp_path / "c.yaml"
    p.write_text('a:\n  b: ${X_A}\n  c: ["x-${X_A}", 7]\n')
    assert load_yaml(p) == {"a": {"b": "1", "c": ["x-1", 7]}}
