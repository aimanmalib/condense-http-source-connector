# Security

Please report vulnerabilities privately through GitHub: **Security → Report a vulnerability** on this repository. Do not open a public issue for them.

This connector listens on a network port. What it does about that, and what it leaves to a proxy in front of it, is in the README under "Limits".

The connector never logs `WEBHOOK_TOKEN`, `HMAC_SECRET`, signatures, `POLL_HEADERS`, `OAUTH2_CLIENT_SECRET`, OAuth access tokens, `KAFKA_PASSWORD`, the NATS credentials
(`NATS_PASSWORD`, `NATS_TOKEN`, `NATS_USER_SEED`, `NATS_NKEY`, `NATS_JWT`, `NATS_CREDS`) or the query string of `POLL_URL`. A user name, password or token
inside `NATS_URL` is refused at start, and the refusal does not repeat it. Text that comes from a sender or from a polled API is quoted before it is logged.
