from copy import deepcopy


UNSET = object()


def pending_query(
    approval_id, project_id=UNSET, run_id=UNSET, gate_node_id=UNSET, expected_data=UNSET
):
    if not isinstance(approval_id, str) or not approval_id:
        return None
    query = {"data.approval_id": approval_id, "type": "approval", "status": "pending"}
    exact = [
        {"$eq": ["$data.approval_id", {"$literal": approval_id}]},
        {"$eq": ["$type", "approval"]},
        {"$eq": ["$status", "pending"]},
    ]
    scoped = any(value is not UNSET for value in (project_id, run_id, gate_node_id))
    if scoped:
        if (
            not isinstance(project_id, str)
            or not project_id
            or (
                gate_node_id is not None
                and (not isinstance(gate_node_id, str) or not gate_node_id.strip())
            )
            or run_id is UNSET
            or (run_id is not None and not isinstance(run_id, str))
            or not isinstance(expected_data, dict)
        ):
            return None
        query.update(project_id=project_id, run_id=run_id)
        query["data.gate_node_id"] = gate_node_id
        exact.extend(
            [
                {"$eq": ["$project_id", {"$literal": project_id}]},
                {"$eq": [{"$ifNull": ["$run_id", None]}, {"$literal": run_id}]},
                {
                    "$eq": [
                        {"$ifNull": ["$data.gate_node_id", None]},
                        {"$literal": gate_node_id},
                    ]
                },
            ]
        )
    if expected_data is not UNSET:
        if not isinstance(expected_data, dict):
            return None
        query["data"] = {"$eq": deepcopy(expected_data)}
    query["$expr"] = {"$and": exact}
    return query


def approvals_query(
    project_id, approval_ids=None, *, run_id=UNSET, before_sequence=UNSET
):
    query = {"project_id": project_id, "type": "approval"}
    exact = [
        {"$eq": ["$project_id", {"$literal": project_id}]},
        {"$eq": ["$type", "approval"]},
    ]
    if approval_ids is not None:
        query["data.approval_id"] = {"$in": approval_ids}
        exact.append({"$in": ["$data.approval_id", {"$literal": approval_ids}]})
    if run_id is not UNSET:
        query["run_id"] = run_id
        exact.append({"$eq": [{"$ifNull": ["$run_id", None]}, {"$literal": run_id}]})
    if before_sequence is not UNSET:
        query.update(status="pending", sequence={"$lte": before_sequence})
        exact.append({"$eq": ["$status", "pending"]})
    query["$expr"] = {"$and": exact}
    return query
