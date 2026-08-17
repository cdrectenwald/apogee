# Contributing to Apogee

Thanks for helping make Apogee a better data-engineering reference.

## Development setup

1. Fork and clone the repository.
2. Create a virtual environment.
3. Run `python -m pip install -e ".[dev]"`.
4. Run `python -m pytest -q`.
5. Run `python -m apogee demo --no-serve`.

Windows contributors can use PowerShell; GNU Make is optional.

## Pull requests

- Keep the local demo green and deterministic.
- Add a test for every correctness or failure-mode change.
- Include measured results for performance claims, including hardware and command.
- Update the LLM request contract when the event schema changes.
- Do not add production-scale claims based only on generated volume math.
- Prefer a focused pull request tied to one requirement or ADR.

Before opening a pull request:

```bash
python -m ruff check .
python -m pytest -q
python -m apogee demo --no-serve
python -m apogee audit
python -m apogee contract-check
```

## Design discussions

Open an issue before introducing a new infrastructure dependency or changing a
public contract. Significant decisions should include an ADR describing the
constraint, decision, alternatives, and consequences.
