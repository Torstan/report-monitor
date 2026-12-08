"""Exercise the provisioned dashboard with inline rows on the local root stack."""

import base64
import json
import re
import unittest
from urllib.request import Request, urlopen

ROWS = r"""(
    SELECT name AS namespace, name AS service_name, name AS metric_name,
           name AS env, name AS host, '' AS tag1, 60 AS count,
           fromUnixTimestamp64Milli(60000) AS timestamp
    FROM (SELECT arrayJoin(['__all__', 'eu\\team', 'l''équipe 北']) AS name)
)"""


def grafana(path, payload=None):
    request = Request(
        "http://127.0.0.1:3000" + path,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={
            "Authorization": "Basic " + base64.b64encode(b"admin:admin").decode(),
            "Content-Type": "application/json",
        },
    )
    with urlopen(request, timeout=10) as response:
        return json.load(response)


class GrafanaFilterTest(unittest.TestCase):
    def test_exact_names_and_all(self):
        dashboard = grafana("/api/dashboards/uid/report-api")["dashboard"]
        variables = dashboard["templating"]["list"]
        panel = next(p for p in dashboard["panels"] if p["title"] == "QPS")
        qps = panel["targets"][0]
        expected = ["__all__", r"eu\team", "l'équipe 北"]
        all_values = {v["name"]: v["allValue"] for v in variables}

        def query(target, selection):
            # /api/ds/query receives SQL after browser variable interpolation.
            sql = re.sub(
                r"\$\{(\w+):sqlstring\}",
                lambda m: selection.get(m[1], all_values[m[1]]),
                target["rawSql"].replace("metrics.realtime_metric", ROWS),
            )
            response = grafana("/api/ds/query", {
                "from": "59999", "to": "60001",
                "queries": [{**target, "rawSql": sql, "format": 1}],
            })
            result = response["results"][target["refId"]]
            self.assertNotIn("error", result)
            return result["frames"][0]["data"]["values"]

        self.assertEqual(query(qps, {})[1], expected)
        self.assertEqual(list(all_values),
                         ["namespace", "service_name", "metric_name", "env", "host"])
        for variable in variables:
            name = variable["name"]
            with self.subTest(variable=name):
                target = {**variable["query"], "datasource": variable["datasource"]}
                values, labels = query(target, {})
                self.assertEqual(labels, expected)
                self.assertEqual(values, [label.encode().hex().upper() for label in labels])
                for value, label in zip(values, labels, strict=True):
                    times, series, rates = query(qps, {name: f"'{value}'"})
                    self.assertEqual((times, series, rates), ([60000], [label], [1]))


if __name__ == "__main__":
    unittest.main()
