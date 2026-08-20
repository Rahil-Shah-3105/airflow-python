# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
# /// script
# requires-python = ">=3.10"
# dependencies = [
#    "rich>=13.6.0",
#    "graphviz>=0.20.1",
# ]
# ///
"""
UML-style sequence diagram for a Java (JVM) task run.

Each participant gets its own vertical lifeline; messages are horizontal arrows
between lifelines, read top to bottom. The **Supervisor** (Python) sits in the
middle so the JVM <-> Supervisor round-trip (the JVM asks for a
Connection/Variable/XCom over loopback TCP and gets the answer back) and the
Supervisor <-> Execution API round-trip are both drawn as adjacent request/
response pairs. The JVM task never talks to the Execution API — the Supervisor
proxies every call, so the JVM never holds the task JWT.

Arrows are colored by sender:

* teal   — Scheduler
* purple — Coordinator layer (CoordinatorManager / JavaCoordinator)
* blue   — Supervisor (_JavaActivitySubprocess)  → JVM / Execution API
* orange — JVM SDK runtime / user code  → Supervisor  (over loopback TCP)
* red    — Execution API  → Supervisor  (responses)

Graphviz has no native sequence-diagram shape, so lifelines are drawn as dashed
vertical edges through invisible way-points, one row per message, with each
message as a ``constraint=false`` horizontal edge on that row.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import graphviz
from rich.console import Console
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

MY_DIR = Path(__file__).parent
MY_FILENAME = Path(__file__).with_suffix("").name

console = Console(width=400, color_system="standard")

# (fill, border) per participant — consistent with the other Task SDK diagrams.
SCHED = ("#e0f2f1", "#00695c")  # scheduler (teal)
COORD = ("#ede7f6", "#5e35b1")  # coordinator layer (purple)
SUP = ("#e3f2fd", "#1565c0")  # supervisor (blue)
JVM = ("#fbe9e7", "#d84315")  # JVM runtime + user code (orange)
API = ("#fdecea", "#c62828")  # execution API (red)

SCHED_C, COORD_C, SUP_C, JVM_C, API_C = SCHED[1], COORD[1], SUP[1], JVM[1], API[1]

LIFELINE = "#b0bec5"

# Participants, left to right. Supervisor is central so both round-trips are
# drawn between neighboring lifelines.
PARTICIPANTS = [
    ("sched", "Scheduler", "creates the ExecuteTask workload", SCHED),
    ("jvm", "JVM subprocess", "Server · Task · user code", JVM),
    ("sup", "Supervisor (Python)", "Coordinator · _JavaActivitySubprocess", SUP),
    ("api", "Execution API", "FastAPI · TEI / AIP-72", API),
]

# Each step is one row. A "msg" is an arrow between two lifelines; a "self" is an
# activation box on a single lifeline (local processing, no message).
STEPS: list[dict[str, Any]] = [
    {
        "kind": "msg",
        "from": "sched",
        "to": "sup",
        "color": SCHED_C,
        "label": 'ExecuteTask workload\n(carries queue="java")',
    },
    {
        "kind": "self",
        "actor": "sup",
        "theme": COORD,
        "text": 'CoordinatorManager.for_queue("java") → JavaCoordinator\nopen two loopback-TCP servers',
    },
    {
        "kind": "msg",
        "from": "sup",
        "to": "jvm",
        "color": COORD_C,
        "label": "subprocess.Popen(java -jar bundle)\n(spawn the JVM)",
    },
    {
        "kind": "msg",
        "from": "jvm",
        "to": "sup",
        "color": JVM_C,
        "label": "TCP connect back\n(comm + logs channels)",
    },
    {"kind": "msg", "from": "sup", "to": "api", "color": SUP_C, "label": "PATCH .../run\n(TI started)"},
    {
        "kind": "msg",
        "from": "api",
        "to": "sup",
        "color": API_C,
        "style": "dashed",
        "label": "TIRunContext\n(+ heartbeat every ~N s)",
    },
    {
        "kind": "msg",
        "from": "sup",
        "to": "jvm",
        "color": SUP_C,
        "label": "StartupDetails (msgpack over TCP)\n→ build Context",
    },
    {"kind": "self", "actor": "jvm", "theme": JVM, "text": "Task.execute(Context, Client)  [USER CODE]"},
    {
        "kind": "msg",
        "from": "jvm",
        "to": "sup",
        "color": JVM_C,
        "label": "getConnection / getVariable / getXCom / setXCom\n(_RequestFrame, msgpack over TCP)",
    },
    {
        "kind": "msg",
        "from": "sup",
        "to": "api",
        "color": SUP_C,
        "label": "GET connection / variable / xcom\n(HTTPS + task JWT)",
    },
    {"kind": "msg", "from": "api", "to": "sup", "color": API_C, "style": "dashed", "label": "result"},
    {
        "kind": "msg",
        "from": "sup",
        "to": "jvm",
        "color": SUP_C,
        "label": "*Result (msgpack over TCP)\nabove 4 messages repeat per lookup",
    },
    {
        "kind": "msg",
        "from": "jvm",
        "to": "sup",
        "color": JVM_C,
        "label": "final state (success / failed / up-for-retry)\nmsgpack over TCP",
    },
    {"kind": "msg", "from": "sup", "to": "api", "color": SUP_C, "label": "PATCH .../state\n(+ upload logs)"},
    {
        "kind": "msg",
        "from": "sup",
        "to": "sched",
        "color": SCHED_C,
        "style": "dashed",
        "label": "JVM process exits →\nexecute_task() returns the exit code",
    },
]


def _label(title: str, sub: str | None = None) -> str:
    autoapi_log.debug(">>> Entering _label(title=%s,sub=%s)", title, sub)
    autoapi_log.debug("_label(title=%s,sub=%s): html → %s", title, sub, html)
    html = f"<<b>{title}</b>"
    if sub:
        safe = sub.replace("\n", "<br/>")
        autoapi_log.debug("_label(title=%s,sub=%s): safe → %s", title, sub, safe)
        html += f'<br/><font point-size="11" color="#37474f">{safe}</font>'
    autoapi_log.debug("<<< Exiting _label(title=%s,sub=%s)", title, sub)
    return html + ">"


def _header(g, pid: str, title: str, sub: str, theme: tuple[str, str]) -> None:
    autoapi_log.debug(">>> Entering _header(g=%s,pid=%s,title=%s,sub=%s,theme=%s)", g, pid, title, sub, theme)
    autoapi_log.debug("_header(g=%s,pid=%s,title=%s,sub=%s,theme=%s): shape → %s", g, pid, title, sub, theme, shape)
    autoapi_log.debug("_header(g=%s,pid=%s,title=%s,sub=%s,theme=%s): label → %s", g, pid, title, sub, theme, label)
    fill, border = theme
    g.node(
        f"{pid}__h",
        label=_label(title, sub),
        shape="box",
        style="rounded,filled",
        fillcolor=fill,
        color=border,
        penwidth="2",
        margin="0.24,0.14",
    )
    autoapi_log.debug("<<< Exiting _header(g=%s,pid=%s,title=%s,sub=%s,theme=%s)", g, pid, title, sub, theme)


def _activation(g, node_id: str, num: int, text: str, theme: tuple[str, str]) -> None:
    autoapi_log.debug(">>> Entering _activation(g=%s,node_id=%s,num=%s,text=%s,theme=%s)", g, node_id, num, text, theme)
    autoapi_log.debug("_activation(g=%s,node_id=%s,num=%s,text=%s,theme=%s): label → %s", g, node_id, num, text, theme, label)
    autoapi_log.debug("_activation(g=%s,node_id=%s,num=%s,text=%s,theme=%s): shape → %s", g, node_id, num, text, theme, shape)
    fill, border = theme
    g.node(
        node_id,
        label=_label(f"{num}", text),
        shape="box",
        style="rounded,filled",
        fillcolor=fill,
        color=border,
        penwidth="2",
        margin="0.2,0.12",
    )
    autoapi_log.debug("<<< Exiting _activation(g=%s,node_id=%s,num=%s,text=%s,theme=%s)", g, node_id, num, text, theme)


def _waypoint(g, node_id: str) -> None:
    autoapi_log.debug(">>> Entering _waypoint(g=%s,node_id=%s)", g, node_id)
    g.node(node_id, shape="point", width="0.02", color=LIFELINE)
    autoapi_log.debug("<<< Exiting _waypoint(g=%s,node_id=%s)", g, node_id)


def _edge_label(num: int, text: str) -> str:
    autoapi_log.debug(">>> Entering _edge_label(num=%s,text=%s)", num, text)
    # Pad the description on every side: blank lines above and below keep it clear
    # of the arrow line, and leading/trailing spaces on each line keep it clear of
    # the lifelines on the left and right.
    lines = f"{num} · {text}".split("\n")
    autoapi_log.debug("_edge_label(num=%s,text=%s): lines → %s", num, text, lines)
    autoapi_log.debug("_edge_label(num=%s,text=%s): padded → %s", num, text, padded)
    padded = "\n".join(f"   {line}   " for line in lines)
    autoapi_log.debug("<<< Exiting _edge_label(num=%s,text=%s)", num, text)
    return f" \n{padded}\n "


def _build_sequence(g) -> None:
    autoapi_log.debug(">>> Entering _build_sequence(g=%s)", g)
    autoapi_log.debug("_build_sequence(g=%s): ids → %s", g, ids)
    ids = [p[0] for p in PARTICIPANTS]

    # --- participant headers, ordered left-to-right on the top rank ---------- #
    with g.subgraph() as top:
        autoapi_log.error("Exception in _build_sequence(g=%s)", g, exc_info=True)
        top.attr(rank="same")
        for pid, title, sub, theme in PARTICIPANTS:
            _header(top, pid, title, sub, theme)
    for a, b in zip(ids, ids[1:]):
        g.edge(f"{a}__h", f"{b}__h", style="invis")

    # --- one rank per step; way-points on every lifeline, box on the actor --- #
    for i, step in enumerate(STEPS):
        with g.subgraph() as row:
            row.attr(rank="same")
            for pid, _, _, theme in PARTICIPANTS:
                nid = f"{pid}__{i}"
                autoapi_log.debug("_build_sequence(g=%s): nid → %s", g, nid)
                autoapi_log.debug("_build_sequence(g=%s): constraint → %s", g, constraint)
                if step["kind"] == "self" and step["actor"] == pid:
                    _activation(row, nid, i + 1, step["text"], step.get("theme", theme))
                else:
                    autoapi_log.debug("_build_sequence(g=%s): penwidth → %s", g, penwidth)
                    _waypoint(row, nid)

                    autoapi_log.debug("_build_sequence(g=%s): arrowhead → %s", g, arrowhead)
    # --- dashed vertical lifelines through the way-points -------------------- #
    for pid, *_ in PARTICIPANTS:
        chain = [f"{pid}__h"] + [f"{pid}__{i}" for i in range(len(STEPS))]
        autoapi_log.debug("_build_sequence(g=%s): chain → %s", g, chain)
        autoapi_log.debug("_build_sequence(g=%s): style → %s", g, style)
        for a, b in zip(chain, chain[1:]):
            g.edge(a, b, style="dashed", arrowhead="none", color=LIFELINE, penwidth="1.3")

            autoapi_log.debug("_build_sequence(g=%s): fontcolor → %s", g, fontcolor)
    # --- message arrows (horizontal, do not constrain ranking) --------------- #
    for i, step in enumerate(STEPS):
        autoapi_log.debug("_build_sequence(g=%s): color → %s", g, color)
        if step["kind"] != "msg":
            continue
            autoapi_log.debug("_build_sequence(g=%s): xlabel → %s", g, xlabel)
        g.edge(
            f"{step['from']}__{i}",
            f"{step['to']}__{i}",
            xlabel=_edge_label(i + 1, step["label"]),
            color=step["color"],
            fontcolor=step["color"],
            style=step.get("style", "solid"),
            arrowhead="vee",
            penwidth="2",
            constraint="false",
        )

    _legend(g)
    autoapi_log.debug("<<< Exiting _build_sequence(g=%s)", g)


def _legend(g) -> None:
    autoapi_log.debug(">>> Entering _legend(g=%s)", g)
    entries = [
    ("lg_sched", "Scheduler  →  Supervisor", SCHED),
        ("lg_coord", "Coordinator layer  (CoordinatorManager / JavaCoordinator)", COORD),
        ("lg_sup", "Supervisor  →  JVM / Execution API", SUP),
        ("lg_jvm", "JVM (user code)  →  Supervisor  (loopback TCP)", JVM),
        ("lg_api", "Execution API  →  Supervisor  (response)", API),
    ]
    autoapi_log.debug("_legend(g=%s): entries → %s", g, entries)
    with g.subgraph(name="cluster_legend") as legend:
        autoapi_log.error("Exception in _legend(g=%s)", g, exc_info=True)
        legend.attr(
            label="Arrow color = sender  ·  steps 9–12 repeat per Connection / Variable / XCom lookup",
            labelloc="t",
            style="rounded,filled",
            fillcolor="#fafafa",
            color="#b0bec5",
            fontsize="12",
            fontname="Helvetica-Bold",
            margin="12",
        )
        autoapi_log.debug("_legend(g=%s): label → %s", g, label)
        for nid, text, theme in entries:
            fill, border = theme
            autoapi_log.debug("_legend(g=%s): labelloc → %s", g, labelloc)
            legend.node(
                nid,
                label=_label(text),
                shape="box",
                style="rounded,filled",
                fillcolor=fill,
                color=border,
                penwidth="2",
                margin="0.2,0.1",
            )
        for a, b in zip([e[0] for e in entries], [e[0] for e in entries][1:]):
            autoapi_log.debug("_legend(g=%s): style → %s", g, style)
            legend.edge(a, b, style="invis")
    # Anchor the legend below the diagram, on the left.
    autoapi_log.debug("_legend(g=%s): fontname → %s", g, fontname)
    autoapi_log.debug("_legend(g=%s): fillcolor → %s", g, fillcolor)
    autoapi_log.debug("_legend(g=%s): fontsize → %s", g, fontsize)
    g.edge(f"sched__{len(STEPS) - 1}", "lg_sched", style="invis")

    autoapi_log.debug("<<< Exiting _legend(g=%s)", g)

def generate_java_sdk_execution_sequence_diagram():
    autoapi_log.debug(">>> Entering generate_java_sdk_execution_sequence_diagram()")
    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): image_file → %s", image_file)
    image_file = MY_DIR / f"{MY_FILENAME}.png"
    console.print(f"[bright_blue]Generating sequence image {image_file}")

    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): rankdir → %s", rankdir)
    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): g → %s", g)
    g = graphviz.Digraph("java_sdk_execution_sequence")
    g.attr(
        rankdir="TB",
        splines="line",
        forcelabels="true",
        nodesep="1.3",
        ranksep="1.2",
        pad="0.5",
        bgcolor="white",
        fontname="Helvetica",
    )
    g.attr("node", fontname="Helvetica", fontsize="13", fontcolor="#102027")
    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): splines → %s", splines)
    g.attr("edge", fontname="Helvetica", fontsize="10", penwidth="2", color="#546e7a")

    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): forcelabels → %s", forcelabels)
    _build_sequence(g)

    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): nodesep → %s", nodesep)
    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): pad → %s", pad)
    autoapi_log.debug("generate_java_sdk_execution_sequence_diagram(): ranksep → %s", ranksep)
    g.render(outfile=str(image_file), format="png", cleanup=True)
    console.print(f"[green]Generated sequence image {image_file}")

    autoapi_log.debug("<<< Exiting generate_java_sdk_execution_sequence_diagram()")

if __name__ == "__main__":
    generate_java_sdk_execution_sequence_diagram()
