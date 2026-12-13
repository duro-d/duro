#!/usr/bin/env python3
"""Check layout and emit disposable rules to parse all Grafana queries with promtool."""

import json
from pathlib import Path


def main():
    dashboard = Path(__file__).parent / "grafana/dashboards/worker.json"
    panels = json.loads(dashboard.read_text())["panels"]
    assert panels
    occupied, ids, rules = set(), set(), []
    for panel in panels:
        number = panel["id"]
        assert number not in ids
        ids.add(number)
        assert panel["datasource"] == {"type": "prometheus", "uid": "duro-prometheus"}
        x, y, w, h = (panel["gridPos"][k] for k in ("x", "y", "w", "h"))
        assert x >= 0 and y >= 0 and w > 0 and h > 0 and x + w <= 24
        for i in range(x, x + w):
            for j in range(y, y + h):
                assert (i, j) not in occupied, f"overlap at {i},{j}"
                occupied.add((i, j))
        targets = panel["targets"]
        assert targets and len({t["refId"] for t in targets}) == len(targets)
        for target in targets:
            expr = target["expr"]
            assert 'job="duro-worker"' in expr
            assert not any(key in expr for key in ["request_id", "worker_id", "object_id"])
            rules.append({"record": f"worker:panel_{number}_{target['refId']}", "expr": expr})
    print(json.dumps({"groups": [{"name": "worker", "rules": rules}]}))


if __name__ == "__main__":
    main()
