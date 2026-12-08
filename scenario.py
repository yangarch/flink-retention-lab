"""Synthetic external logs and a separate batch reference join for calendar D1."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

ZONE = ZoneInfo("Asia/Seoul")


def event(kind, user, event_id, time, game="alpha"):
    return dict(game_id=game, user_id=user, event_id=event_id, kind=kind, event_time=time)


def fixture():
    a = event("login", "a", "a-login", "2026-12-08T09:00:00+09:00")
    b = event("login", "b", "b-login", "2026-12-08T13:00:00+09:00")
    return {
        "installs": [event("install", u, f"{u}-install", "2026-12-07T12:00:00+09:00") for u in "abc"] + [
            event("install", "a", "a-install", "2026-12-07T12:00:00+09:00", "beta"),
            event("install", "z", "z-install", "2026-12-06T12:00:00+09:00")],
        "first_return": [a, a, event("login", "a", "a-repeat", "2026-12-08T10:00:00+09:00"),
            event("login", "b", "b-same-day", "2026-12-07T15:00:00+09:00"),
            event("login", "z", "z-day2", "2026-12-08T09:00:00+09:00"),
            event("login", "a", "beta-login", "2026-12-08T09:00:00+09:00", "beta")],
        "login_before_install": [event("login", u, f"{u}-early-login", "2026-12-08T11:00:00+09:00") for u in "df"],
        "late_install_d": [event("install", "d", "d-install", "2026-12-07T13:00:00+09:00")],
        "late_install_e": [event("install", "e", "e-install", "2026-12-07T13:00:00+09:00")],
        "after_checkpoint": [b],
        "during_outage": [event("login", "c", "c-login", "2026-12-08T14:00:00+09:00"), b,
            event("login", "a", "a-repeat2", "2026-12-08T14:00:00+09:00")],
        "install_after_recovery": [event("install", "f", "f-install", "2026-12-07T13:00:00+09:00")],
        # Delivered after events dated Dec 9; its actual activity time is still Dec 8 KST.
        "day_boundary": [event("login", "e", "e-day2", "2026-12-08T15:00:00Z")],
        "delayed_day1": [event("login", "e", "e-late", "2026-12-08T14:59:59Z")],
        "conflicts": [event("login", "a", "a-login", "2026-12-08T09:01:00+09:00"),
            event("install", "b", "b-repeat-install", "2026-12-07T12:00:00+09:00"),
            event("install", "b", "b-conflict-install", "2026-12-06T12:00:00+09:00")],
    }


def batch_reference(events):
    """Batch join: distinct login dates joined to the first canonical install per game/user.

    No Flink counters/deltas/checkpoint state is shared with this oracle.
    Duplicate event IDs retain their first payload, matching the input contract.
    """
    first_events = {}
    for e in events:
        first_events.setdefault((e["game_id"], e["user_id"], e["event_id"]), e)
    installs, logins = {}, set()
    for e in first_events.values():
        day = datetime.fromisoformat(e["event_time"].replace("Z", "+00:00")).astimezone(ZONE).date()
        key = (e["game_id"], e["user_id"])
        if e["kind"] == "install":
            installs.setdefault(key, day)
        elif e["kind"] == "login":
            logins.add((*key, day))
    groups = {}
    for (game, user), cohort in installs.items():
        key = (game, cohort.isoformat())
        row = groups.setdefault(key, dict(game_id=game, cohort_date=cohort.isoformat(),
            activity_date=(cohort + timedelta(days=1)).isoformat(), installed_users=0, returned_users=0))
        row["installed_users"] += 1
        row["returned_users"] += int((game, user, cohort + timedelta(days=1)) in logins)
    return [groups[key] for key in sorted(groups)]
