"""Connect associations to PlantUML stick figures.

From the repository root, render the figures and adjust the endpoints:
    plantuml -charset UTF-8 -tsvg -o .. assets/report/uml/uc-*.puml
    python3 assets/report/uml/connect_actor_links.py assets/report/uc-*.svg

PlantUML 1.2025.10 clips links to the actor and label's shared bounding box.
The report's use cases use a single column, so links can join each actor's
hand to the facing edge of its use case without overlapping the labels.
"""

import re
import sys
from pathlib import Path
from xml.etree import ElementTree as ET

SVG = "http://www.w3.org/2000/svg"
ET.register_namespace("", SVG)
ET.register_namespace("xlink", "http://www.w3.org/1999/xlink")


def connect_links(path: Path) -> None:
    tree = ET.parse(path, parser=ET.XMLParser(target=ET.TreeBuilder(insert_comments=True)))
    actors = {}
    use_cases = {}
    for entity in tree.findall(f'.//{{{SVG}}}g[@class="entity"]'):
        ellipse = entity.find(f"{{{SVG}}}ellipse")
        if ellipse is None:
            continue
        entity_id = entity.attrib["data-entity"]
        figure = entity.find(f"{{{SVG}}}path")
        if figure is None:
            use_cases[entity_id] = tuple(float(ellipse.attrib[key]) for key in ("cx", "cy", "rx"))
        else:
            segments = re.findall(r"M([\d.]+),([\d.]+) L([\d.]+),([\d.]+)", figure.attrib["d"])
            left, y, right, _ = next(segment for segment in segments if segment[1] == segment[3])
            actors[entity_id] = (float(left), float(y), float(right))

    for link in tree.findall(f'.//{{{SVG}}}g[@class="link"]'):
        first = link.attrib["data-entity-1"]
        second = link.attrib["data-entity-2"]
        forward = first in actors and second in use_cases
        actor, use_case = (first, second) if forward else (second, first)
        if actor not in actors or use_case not in use_cases:
            continue
        association = link.find(f"{{{SVG}}}path")
        if association is None or len(link) != 1 or "stroke-dasharray" in association.attrib["style"]:
            continue

        left, arm, right = actors[actor]
        center_x, center_y, radius = use_cases[use_case]
        actor_on_left = right < center_x
        hand = (right if actor_on_left else left, arm)
        edge = (center_x - radius if actor_on_left else center_x + radius, center_y)
        (x1, y1), (x2, y2) = (hand, edge) if forward else (edge, hand)
        bend = (x2 - x1) * 0.42
        association.set(
            "d",
            f"M{x1:g},{y1:g} C{x1 + bend:g},{y1:g} {x2 - bend:g},{y2:g} {x2:g},{y2:g}",
        )

    path.write_bytes(ET.tostring(tree.getroot(), encoding="utf-8") + b"\n")


if __name__ == "__main__":
    for filename in sys.argv[1:]:
        connect_links(Path(filename))
