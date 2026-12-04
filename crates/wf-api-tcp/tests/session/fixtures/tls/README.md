Test-only TLS fixtures for `session::tls`: a CA (`ca.crt`), a server
certificate for `localhost` and `127.0.0.1` (`server.crt`, `server.key`)
and a client certificate (`client.crt`, `client.key`), all ECDSA P-256,
signed by the CA and valid until 2126. The CA's key was discarded.
They secure nothing; never use them outside these tests.
