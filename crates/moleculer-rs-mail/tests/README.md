# Tests

`smtp.rs` runs a small SMTP server inside the test and needs nothing else.

Three tests in `tls.rs` need a CA and a server certificate for `localhost` and are ignored by
default. Make throwaway ones in an empty directory:

```bash
mkdir -p /tmp/mrs-smtp-tls && cd /tmp/mrs-smtp-tls && openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -subj "/CN=test-ca" -days 30
```

```bash
cd /tmp/mrs-smtp-tls && openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj "/CN=localhost" && printf "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n" > ext.cnf && openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out server.crt -days 30 -extfile ext.cnf
```

Then point `TEST_SMTP_TLS_DIR` at it (it must hold `ca.crt`, `server.crt` and `server.key`):

```bash
TEST_SMTP_TLS_DIR=/tmp/mrs-smtp-tls cargo test -p moleculer-rs-mail --test tls -- --ignored
```
