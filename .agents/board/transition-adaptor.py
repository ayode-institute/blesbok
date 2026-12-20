#!/usr/bin/env python3
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute
#
# transition-adaptor.py — apply one route transition to this project's board.
#
# The transition is the unit of change, and the mapping from a transition to a
# status lives beside this file in transition-map.json. A transition the map
# does not name is refused, never guessed. The map is repository-owned; there is
# no global board table.

import argparse
import json
import os
import subprocess
import sys

DEFAULT_TABLE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "transition-map.json")


def gh(*args: str) -> str:
    """Run gh and return stdout, refusing on non-zero exit."""
    result = subprocess.run(["gh", *args], capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args)}: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout


def gh_json(*args: str):
    return json.loads(gh(*args) or "null")


def parse_locator(locator: str) -> tuple[str, str, int]:
    """Split owner/repo#number."""
    if "#" not in locator:
        raise ValueError(f"locator {locator!r} is not owner/repo#number")
    repository, number = locator.rsplit("#", 1)
    owner, _, name = repository.partition("/")
    if not owner or not name or not number.isdigit():
        raise ValueError(f"locator {locator!r} is not owner/repo#number")
    return owner, f"{owner}/{name}", int(number)


def project_item_id(project: dict, owner: str, repository: str, number: int) -> str | None:
    """Find the project item for an issue."""
    query = (
        "query($owner:String!,$repo:String!,$number:Int!){"
        "repository(owner:$owner,name:$repo){issue(number:$number){projectItems(first:20){nodes{id project{number}}}}}"
        "}"
    )
    data = gh_json(
        "api", "graphql",
        "-f", f"query={query}",
        "-F", f"owner={owner}",
        "-F", f"repo={repository.split('/')[1]}",
        "-F", f"number={number}",
    )
    nodes = (
        data.get("data", {})
        .get("repository", {})
        .get("issue", {})
        .get("projectItems", {})
        .get("nodes", [])
    )
    for node in nodes:
        if (node.get("project") or {}).get("number") == project["number"]:
            return node.get("id")
    return None


def current_status(project: dict, item_id: str) -> str | None:
    query = (
        "query($item:ID!){node(id:$item){... on ProjectV2Item{"
        "fieldValues(first:20){nodes{... on ProjectV2ItemFieldSingleSelectValue{name field{... on ProjectV2SingleSelectField{name}}}}}}}}"
    )
    data = gh_json("api", "graphql", "-f", f"query={query}", "-F", f"item={item_id}")
    # gh returns the GraphQL envelope, so the payload is under "data": reading
    # "node" from the envelope is how this silently reported every status unset.
    nodes = (((data.get("data") or {}).get("node") or {}).get("fieldValues") or {}).get("nodes") or []
    for node in nodes:
        field = (node.get("field") or {}).get("name")
        if field == "Status":
            return node.get("name")
    return None


def set_status(project: dict, item_id: str, option_name: str) -> None:
    option_id = project["statusOptions"].get(option_name)
    if not option_id:
        raise ValueError(f"status {option_name!r} is not an option of the project field")
    mutation = (
        "mutation($project:ID!,$item:ID!,$field:ID!,$option:String!){"
        "updateProjectV2ItemFieldValue(input:{projectId:$project,itemId:$item,fieldId:$field,"
        "value:{singleSelectOptionId:$option}}){clientMutationId}}"
    )
    gh(
        "api", "graphql",
        "-f", f"query={mutation}",
        "-F", f"project={project['id']}",
        "-F", f"item={item_id}",
        "-F", f"field={project['statusFieldId']}",
        "-F", f"option={option_id}",
    )


def labels(repository: str, number: int) -> set[str]:
    out = gh_json("issue", "view", str(number), "--repo", repository, "--json", "labels")
    return {label["name"] for label in out.get("labels", [])}


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Apply one route transition to the project board.")
    parser.add_argument("--envelope", help="envelope file; stdin when omitted")
    parser.add_argument("--table", default=DEFAULT_TABLE, help="transition table")
    parser.add_argument("--dry-run", action="store_true", help="print what would change")
    parser.add_argument("--now", help="override the envelope's timestamp (tests)")
    args = parser.parse_args(argv)

    table = json.loads(open(args.table, encoding="utf-8").read())
    if not table.get("enabled", False):
        print("transition-adaptor: board is disabled for this project")
        return 0
    raw = open(args.envelope, encoding="utf-8").read() if args.envelope else sys.stdin.read()
    envelope = json.loads(raw)

    issue = envelope.get("issue") or {}
    if (issue.get("provider") or "github") != "github":
        print(f"board-transition: provider {issue.get('provider')!r} is not handled here", file=sys.stderr)
        return 3
    owner, repository, number = parse_locator(issue.get("locator", ""))
    edge = envelope.get("edge", "")
    outcome = (envelope.get("outcome") or "completed").lower()

    project = table["project"]
    actions: list[str] = []

    # A resume is the operator acting on the issue: the route is being managed
    # again, so the mark the stop removed goes back on and no status changes
    # (#8380). Hartebeest announces it with outcome "resumed" and a self-edge, so
    # this branch reads the outcome, not the edge.
    if outcome == "resumed":
        if table["entrainedLabel"] in labels(repository, number):
            print(f"board-transition: {repository}#{number} already carries {table['entrainedLabel']}")
            return 0
        if args.dry_run:
            print(f"would add label {table['entrainedLabel']} on {repository}#{number}")
            return 0
        gh("issue", "edit", str(number), "--repo", repository, "--add-label", table["entrainedLabel"])
        print(f"board-transition: {repository}#{number} add label {table['entrainedLabel']} (resumed)")
        return 0

    # A stop or an abandonment is not a transition to a new status: the issue is
    # no longer being handled, so the label comes off and the status stays where
    # the work reached it.
    terminal_states = set(table.get("stops", {}).get("terminalStates", ["abandoned", "archived"]))
    if outcome in ("stopped", "abandoned") or envelope.get("to") in terminal_states:
        if table["stops"].get("removeEntrainedLabel"):
            if table["entrainedLabel"] in labels(repository, number):
                actions.append(f"remove label {table['entrainedLabel']}")
        if not actions:
            print(f"board-transition: {repository}#{number} already carries no {table['entrainedLabel']}")
            return 0
        if args.dry_run:
            print(f"would {actions[0]} on {repository}#{number}")
            return 0
        gh("issue", "edit", str(number), "--repo", repository, "--remove-label", table["entrainedLabel"])
        print(f"board-transition: {repository}#{number} {actions[0]}")
        return 0

    rule = table["edges"].get(edge)
    # `{}` is a rule: the edge is known and changes nothing. Only a missing rule is
    # refused, because a refusal is the difference between "the board already says
    # this" and "someone has to decide what this edge means".
    if rule is None:
        print(
            f"board-transition: edge {edge!r} has no rule in {os.path.basename(args.table)}; "
            "add one rather than guessing",
            file=sys.stderr,
        )
        return 2

    item_id = project_item_id(project, owner, repository, number)
    if not item_id:
        print(f"board-transition: {repository}#{number} is not on project {project['number']}", file=sys.stderr)
        return 4

    if rule.get("entrained") == "add" and table["entrainedLabel"] not in labels(repository, number):
        actions.append(f"add label {table['entrainedLabel']}")

    wanted = rule.get("status")
    if wanted:
        have = current_status(project, item_id)
        if have != wanted:
            actions.append(f"status {have or '(unset)'} -> {wanted}")

    if not actions:
        if wanted:
            print(f"board-transition: {repository}#{number} is already {wanted} for {edge}")
        else:
            print(f"board-transition: {repository}#{number} needs no change for {edge}")
        return 0

    if args.dry_run:
        print(f"would {', '.join(actions)} on {repository}#{number}")
        return 0

    if rule.get("entrained") == "add":
        gh("issue", "edit", str(number), "--repo", repository, "--add-label", table["entrainedLabel"])
    if wanted:
        set_status(project, item_id, wanted)
    print(f"board-transition: {repository}#{number} {', '.join(actions)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
