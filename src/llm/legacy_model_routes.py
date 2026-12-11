def pin_model(model, provider, rows, *, known_providers=(), legacy_routes=None):
    from llm.selected_model_routes import SelectedModelRoute

    if isinstance(model, SelectedModelRoute):
        return model
    if isinstance(model, str) and model in (legacy_routes or {}):
        return legacy_routes[model]
    if not isinstance(model, str) or not model:
        return model
    previous_matches = {
        row["native_model_id"]
        for row in rows
        if row.get("canonical_model_id") == model
        and str(row.get("native_model_id", "")).startswith(provider + "/")
        and row["native_model_id"] != model
    }
    if len(previous_matches) > 1:
        raise ValueError(f"Previous Bifrost route is ambiguous for {model!r}")
    if previous_matches:
        return next(iter(previous_matches))
    providers = set(known_providers) | {
        str(row.get("native_model_id", "")).split("/", 1)[0] for row in rows
    }
    if (
        model.startswith(provider + "/")
        or model.count("/") > 1
        or ("/" in model and model.split("/", 1)[0] in providers)
    ):
        return model
    candidates = {
        row["native_model_id"]
        for row in rows
        if str(row.get("native_model_id", "")).startswith(provider + "/")
        and (
            row.get("canonical_model_id") == model
            or row["native_model_id"] == provider + "/" + model
            or ("/" not in model and row["native_model_id"].rsplit("/", 1)[-1] == model)
        )
    }
    if len(candidates) > 1:
        raise ValueError(f"Previous Bifrost route is ambiguous for {model!r}")
    if candidates:
        return next(iter(candidates))
    return model if "/" not in model else provider + "/" + model


def bind_legacy_model_routes(
    previous, rows, provider, known_providers=(), previous_rows=()
):
    bindings = dict(previous or {})
    candidates = {}
    if not provider:
        return bindings
    for row in previous_rows:
        canonical, native = row.get("canonical_model_id"), row.get(
            "native_model_id", ""
        )
        if canonical and canonical != native and native.startswith(provider + "/"):
            bindings.setdefault(canonical, native)
    for row in rows:
        route = row.get("native_model_id", "")
        if route.startswith(provider + "/"):
            name = route.rsplit("/", 1)[-1]
            candidates.setdefault(name, set()).add(route)
            qualified = route[len(provider) + 1 :]
            providers = set(known_providers) | {
                str(row.get("native_model_id", "")).split("/", 1)[0] for row in rows
            }
            if "/" in qualified and qualified.split("/", 1)[0] not in providers:
                candidates.setdefault(qualified, set()).add(route)
    for name, routes in candidates.items():
        if len(routes) == 1:
            bindings.setdefault(name, next(iter(routes)))
    return bindings
