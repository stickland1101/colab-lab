# Taste

- Never write secrets (tokens, passwords, client secrets) into reports, logs, or code comments; redact/omit them even in debug output. Confidence: 0.7
- Prefers work isolated on a new feature branch with commits, leaving `main` untouched. Confidence: 0.6
- Reports/documentation must only state what was actually verified (tests run, behavior confirmed); explicitly forbids writing unverified claims. Confidence: 0.7
- Prefers minimal, surgical changes — wiring plus necessary logic tweaks only; do not refactor surrounding components as part of a task. Confidence: 0.6
