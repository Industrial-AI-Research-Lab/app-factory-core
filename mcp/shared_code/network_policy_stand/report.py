"""Machine-readable results even when cluster preparation fails."""

import json
from pathlib import Path
from xml.etree import ElementTree as ET


def save(report):
    out = Path("/out")
    (out / "results.json").write_text(json.dumps(report, indent=2) + "\n")
    suite = ET.Element("testsuite", name="network-policy-dataplane")
    failures = 0
    count = 0
    for phase in report["phases"]:
        for item in phase["cases"]:
            count += 1
            case = ET.SubElement(
                suite, "testcase", classname=phase["name"], name=item["id"]
            )
            if item["expected"] != item["actual"]:
                failures += 1
                ET.SubElement(
                    case,
                    "failure",
                    message=f"expected={item['expected']} actual={item['actual']}",
                ).text = item["detail"]
    if report.get("error") or report.get("cleanup_error"):
        count += 1
        failures += 1
        case = ET.SubElement(suite, "testcase", classname="stand", name="lifecycle")
        ET.SubElement(case, "failure").text = report.get("error", "") + report.get(
            "cleanup_error", ""
        )
    suite.set("tests", str(count))
    suite.set("failures", str(failures))
    ET.ElementTree(suite).write(
        out / "junit.xml", encoding="utf-8", xml_declaration=True
    )
