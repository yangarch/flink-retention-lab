# Flink retention lab

This repository is a standalone local experiment using synthetic external install/login logs.
The maintained definition is calendar-day D1 in `Asia/Seoul`, not a rolling 24-hour interval.

- Preserve exact distinct-user counts and first canonical install per `(game_id, user_id)`.
  A different install date is classified for inspection, not silently treated as a correction or reinstall.
- Keep the Python batch reference separate from Flink transition counters. Changes to business semantics
  must update documented assumptions and explicit scenario expectations before accepting new results.
- Build and run Java contract tests with `docker compose build`.
- Run reference tests with `python3 -m unittest discover -s tests -v`.
- Run real integration and crash recovery with `python3 lab.py verify` after `python3 lab.py reset`
  when old lab containers exist. `reset` deletes only this Compose project's experiment data.
- Keep runtime logs in ignored `results/latest`; preserve selected synthetic reports under a dated directory.
  Preserve source hashes and distinguish an old report from a fresh run.
- The Kafka/managed-state/JDBC boundaries matter: JDBC uses at-least-once absolute UPSERTs.
  Do not claim transactional E2E exactly-once or production throughput/HA from the local test.
- Existing runtime services, external accounts, GitHub visibility, publishing and deployment are outside
  the scope of a local experiment change unless the user authorizes them.
