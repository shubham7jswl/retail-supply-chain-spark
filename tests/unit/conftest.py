def make_inventory_fixture(tmp_path):
    """Local CSV inventory source for 2026-01-01: 2 good rows + 1 unparseable row."""
    d = tmp_path / "landing" / "inventory" / "dt=2026-01-01"
    d.mkdir(parents=True)
    (d / "part-0.csv").write_text("snapshot_date,warehouse_id,product_id,on_hand,on_order\n"
                                  "2026-01-01,1,1,5,0\n2026-01-01,1,2,0,10\n2026-01-01,x,3,5,0\n")
    return {"inventory_snapshots": {"type": "local", "format": "csv", "path": str(tmp_path / "landing" / "inventory"),
                                    "schema": "inventory_snapshots"}}
