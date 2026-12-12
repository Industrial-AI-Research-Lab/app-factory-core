"""The stand's scenarios, written once. Data only: no import from the stand, so anything may read it.

`tests/test_chain.py` takes the whole-chain scenario (the graph and the answers it must give);
`tests/test_scenarios.py` runs every failure scenario through `tests/scenario_runner.py`.

A scenario says what the caller sends, what breaks and what must come back; the runner decides how the break is made.
"""

from dataclasses import dataclass, field

# Faults the runner can apply: dependency -> ways. Anything else is rejected when the Fault is built.
FAULTS = {
    "jev": ("http500",),
}


@dataclass(frozen=True)
class Fault:
    dependency: str
    how: str

    def __post_init__(self):
        if self.how not in FAULTS.get(self.dependency, ()):
            raise ValueError(f"unknown fault {self.dependency}/{self.how}; known: {FAULTS}")


@dataclass(frozen=True)
class Expect:
    """What a failure must look like. `log` is a fragment the service log must contain (it says what failed)."""

    code: str
    stage: str | None = None  # Semantic: the stage in the structured error
    retryable: bool | None = None  # Semantic: may the caller try again
    log: str | None = None
    max_seconds: float = 90.0  # a regression to "wait forever on the dependency" is what this catches


@dataclass(frozen=True)
class Scenario:
    id: str
    title: str
    kind: str  # "normal" or "failure"
    tool: str
    arguments: dict = field(default_factory=dict)
    fault: Fault | None = None
    expect: Expect | None = None

    def __post_init__(self):
        if self.kind not in ("normal", "failure") or (self.kind == "failure") != (self.expect is not None):
            raise ValueError(f"{self.id}: a failure scenario has an expectation, a normal one does not")


def work(name: str, measurement: str = "m3", **extra) -> dict:
    return {"id": "W1", "name": name, "volume": 1, "measurement": measurement, "hierarchy_id": "S1", **extra}


def project_graph(**changes) -> dict:
    """A two-work graph whose names exist in the stand's normative catalog.

    Coherent on purpose: the real Jev refuses a category that does not fit the hierarchy and maps the work to "none".
    """
    graph = {
        "schema_version": "project-graph/v1",
        "hierarchy": [
            {"id": "O1", "name": "Concrete works", "level": 1},
            {"id": "S1", "name": "Roofing works", "level": 2, "parent_id": "O1"},
        ],
        "works": [
            {"id": "W1", "name": "Foundation pouring", "volume": 10, "measurement": "m3", "hierarchy_id": "O1"},
            {
                "id": "W2",
                "name": "Roof insulation",
                "volume": 50,
                "measurement": "m2",
                "hierarchy_id": "S1",
                "edges": [["W1", "FS", 0]],
            },
        ],
    }
    return {**graph, **changes}


JEV_FAILURE_LIMIT = 3  # semantic graph_mapping.CHOICE_FAILURE_LIMIT; a test compares the two so this cannot go stale


def failing_jev_graph() -> dict:
    """A graph with as many works as Jev failures in a row needed to end the mapping.

    One failed typed choice only sends its work to review; `CHOICE_FAILURE_LIMIT` failures in a row fail the mapping.
    The works are existing catalog works, all under the first hierarchy node.
    """
    units = (("Foundation pouring", "m3"), ("Concrete columns", "m3"), ("Trench excavation", "m3"),
             ("Soil compaction", "m2"), ("Roof framing", "m2"))
    count = JEV_FAILURE_LIMIT
    works = [
        {"id": f"W{i + 1}", "name": units[i % len(units)][0], "volume": 10, "measurement": units[i % len(units)][1],
         "hierarchy_id": "O1"}
        for i in range(count)
    ]
    return project_graph(works=works)


# The planning table the stand prepares in S3 for Planning scenarios; the runner stores it under this name.
GOOD_TABLE = "inputs/good.csv"
PLANNING = {"algorithm": "topological", "optimization_objective": "min_time"}
MAPPING_FAILED = Expect("E_GRAPH_MAPPING_FAILED", "mapping", True, log="stage=mapping error_type=")

CHAIN = Scenario(
    id="chain",
    title="Граф проекта через Semantic и S3 в Planning и обратно в S3",
    kind="normal",
    tool="map_project_graph",
    arguments={"project": project_graph(), "planning": PLANNING},
)
# The catalog holds a work named exactly like each project work, so each must map to its own name.
CHAIN_STANDARD_NAMES = {item["id"]: item["name"] for item in project_graph()["works"]}

SCENARIOS = (
    CHAIN,
    Scenario(
        "jev-server-error",
        "Jev отвечает ошибкой сервера 500 на каждый выбор",
        "failure",
        "map_project_graph",
        {"project": failing_jev_graph()},
        Fault("jev", "http500"),
        MAPPING_FAILED,
    ),
    Scenario(
        "graph-with-a-cycle",
        "В графе работы ждут друг друга",
        "failure",
        "map_project_graph",
        {
            "project": project_graph(
                works=[
                    work("Foundation pouring", edges=[["W2", "FS", 0]]),
                    {**work("Roof insulation", "m2"), "id": "W2", "edges": [["W1", "FS", 0]]},
                ]
            )
        },
        None,
        Expect("E_GRAPH_CYCLE", "validation", False),
    ),
)


def failures() -> tuple[Scenario, ...]:
    return tuple(scenario for scenario in SCENARIOS if scenario.kind == "failure")
