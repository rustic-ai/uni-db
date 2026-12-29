"""Fixture for ogm-state: the core changes the state."""


def track(session, entity):
    entity._vid = 1
