import unittest
from scenario import batch_reference, event


class ReferenceJoinTests(unittest.TestCase):
    def test_calendar_day_and_timezone_boundary(self):
        events = [event("install", "a", "i", "2026-12-07T23:59:00+09:00"),
                  event("login", "a", "l1", "2026-12-07T15:00:00Z"),
                  event("login", "a", "l2", "2026-12-08T15:00:00Z")]
        self.assertEqual(batch_reference(events), [dict(game_id="alpha", cohort_date="2026-12-07",
            activity_date="2026-12-08", installed_users=1, returned_users=1)])

    def test_before_install_join_and_user_identity_are_game_scoped(self):
        events = [event("login", "a", "l", "2026-12-08T09:00:00+09:00"),
                  event("install", "a", "i", "2026-12-07T09:00:00+09:00"),
                  event("install", "a", "i", "2026-12-07T09:00:00+09:00", "beta")]
        rows = batch_reference(events)
        self.assertEqual([(r["game_id"], r["installed_users"], r["returned_users"]) for r in rows],
                         [("alpha", 1, 1), ("beta", 1, 0)])

    def test_first_event_payload_and_canonical_install_remain_authoritative(self):
        events = [event("install", "a", "i", "2026-12-07T09:00:00+09:00"),
                  event("login", "a", "l", "2026-12-08T09:00:00+09:00"),
                  event("login", "a", "l", "2026-12-09T09:00:00+09:00"),
                  event("install", "a", "i2", "2026-12-06T09:00:00+09:00")]
        row = batch_reference(events)[0]
        self.assertEqual((row["cohort_date"], row["installed_users"], row["returned_users"]),
                         ("2026-12-07", 1, 1))


if __name__ == "__main__":
    unittest.main()
