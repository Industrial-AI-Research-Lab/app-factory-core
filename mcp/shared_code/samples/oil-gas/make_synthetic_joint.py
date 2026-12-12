"""Builds `joint-reference-synthetic.json`, an invented stand-in for the real joint reference.

    python make_synthetic_joint.py

Run once; the result is committed. The real file (`mcp/planning/data/`, git-ignored) is project data and never
enters the repository. This one keeps the record layout of `planning_adapter.catalog_import`, the same kinds of
ids and units, 1 to 9 resources per work and NaN rank for equipment. Names come from the word lists below;
numbers from a fixed seed.
"""

import json
import math
import random
from pathlib import Path

HERE = Path(__file__).resolve().parent
COUNT = 240
VERBS = ["Монтаж", "Демонтаж", "Укладка", "Сборка", "Наладка", "Проверка", "Подготовка", "Установка", "Окраска", "Крепление"]
THINGS = ["секции", "модуля", "блока", "узла", "стенда", "панели", "рамы", "кассеты", "ниши", "каркаса"]
KINDS = ["типа А", "типа Б", "типа В", "серии 1", "серии 2", "серии 3", "исполнения К", "исполнения М"]
SECTIONS = ["Участок Альфа", "Участок Бета", "Участок Гамма", "Участок Дельта", "Участок Сигма", "Участок Омега"]
BLOCKS = ["Блок 1", "Блок 2", "Блок 3", "Блок 4", "Блок 5", "Блок 6", "Блок 7"]
UNITS = ["шт"] * 6 + ["км"] * 4 + ["м"] * 4 + ["м2"] * 2 + ["стык"] * 2 + ["м3"] * 2 + ["компл"] * 2 + ["т", "га", "т/км"]
PEOPLE = ["ЗОРК", "ПЛИМ", "ВЕРД", "КАНТ", "ЛУМБ", "ТРЕС", "НАВР", "ФЕЛД", "ГРОМ", "ЮСТЫ", "БРАН", "ХОЛТ"]
PEOPLE_NAMES = ["Рабочий-сборщик", "Рабочий-наладчик", "Рабочий-монтажник", "Рабочий-крепильщик", "Оператор стенда", "Оператор линии"]
MACHINES = ["Манипулятор", "Подъёмник", "Тележка", "Компрессор", "Генератор", "Стенд испытательный", "Лебёдка", "Платформа"]


def people(rng: random.Random) -> list[dict]:
    codes = rng.sample(PEOPLE, 6)
    return [
        {"id": f"Р.{code}{rng.randint(3, 7)}", "name": f"{rng.choice(PEOPLE_NAMES)} {rng.randint(2, 6)} разряда"}
        for code in codes
    ]


def equipment(rng: random.Random) -> list[dict]:
    # Equipment ids start with 8 or 9 so that the invented ids are visibly invented.
    codes = {f"{rng.choice((8, 9))}.{rng.randint(1, 6)}.{rng.randint(1, 9)}.{rng.randint(1, 9)}" for _ in range(12)}
    return [{"id": code, "name": f"{rng.choice(MACHINES)} {rng.choice('КЛМНП')}-{rng.randint(10, 99)}"} for code in sorted(codes)]


def build() -> list[dict]:
    rng = random.Random(20261023)
    pool_people, pool_equipment = [people(rng) for _ in range(4)], equipment(rng)
    records, names = [], set()
    while len(records) < COUNT:
        name = f"{rng.choice(VERBS)} {rng.choice(THINGS)} {rng.choice(KINDS)}-{rng.randint(1, 40)}"
        if name in names:
            continue
        names.add(name)
        crew = rng.sample(rng.choice(pool_people), rng.randint(1, 4)) + rng.sample(pool_equipment, rng.randint(0, 5))
        resources = [
            {
                "id": item["id"],
                "name": item["name"],
                "count": rng.choices([1, 2, 3, 4, 5, 8], weights=[70, 14, 6, 5, 3, 2])[0],
                "rank": float(rng.randint(2, 8)) if item["id"].startswith("Р.") else math.nan,
                "perf": round(math.exp(rng.uniform(math.log(0.5), math.log(400))), 3),
            }
            for item in crew
        ]
        hierarchy = rng.choice(SECTIONS) + (f" || {rng.choice(BLOCKS)}" if rng.random() < 0.63 else "")
        records.append(
            {
                "job_name": name,
                "id": f"Z{len(records) + 1:04d}",
                "measurement": rng.choice(UNITS),
                "hierarchy": hierarchy,
                "perf": round(math.exp(rng.uniform(math.log(0.01), math.log(300))), 4),
                "resources": resources,
            }
        )
    return records


if __name__ == "__main__":
    # NaN is written as the bare literal NaN, as in the real file; the importer reads it with json.loads.
    records = (
        "".join(line.strip() for line in json.dumps(record, ensure_ascii=False, indent=1).splitlines())
        for record in build()
    )
    (HERE / "joint-reference-synthetic.json").write_text(
        "[\n" + ",\n".join(records) + "\n]\n", encoding="utf-8"
    )
    print("[SAMPLES] wrote joint-reference-synthetic.json")
