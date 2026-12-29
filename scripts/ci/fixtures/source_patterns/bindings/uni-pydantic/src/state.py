"""Fixture for ogm-state."""


def outside_the_core(session, entity):
    entity._vid = 1
    session._pending_new.append(entity)
    session._identity_map[("P", 1)] = entity
    del session._identity_map[("P", 1)]
    entity._dirty |= {"name"}
    entity._mark_clean()
    session._changed: dict = {}


def reads(session, entity):
    # entity._vid = 1
    if entity._vid == 1:
        return session._identity_map.get(("P", 1))
    return {"vid": entity._vid, "dirty": sorted(entity._dirty)}
