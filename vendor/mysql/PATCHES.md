# Local TLS parser maintenance

This directory contains the verified crates.io mysql 28.0.4 release. The
upstream archive checksum and repository are recorded in `UPSTREAM.json`.
Both upstream licenses are retained. `Cargo.toml.orig` is the unmodified
upstream manifest for provenance; Cargo uses the patched `Cargo.toml`.

The local patch removes the unmaintained rustls-pemfile dependency and calls
the maintained `rustls::pki_types::pem::PemObject` parsers directly. Certificate
chains, PEM/DER fallback, and PKCS#1/PKCS#8/SEC1 key selection retain the
upstream behavior. Parser failures remain errors. CA and hostname verification,
dangerous opt-in flags, cipher suites, protocol negotiation, and client
authentication are unchanged.

TLS configuration also explicitly selects the feature-requested crypto provider
when no process-wide default is installed (ring wins if both client features
are enabled). This avoids rustls's ambiguous-provider panic when the application
uses AWS-LC for server-side post-quantum TLS and ring for outbound connections.
An explicitly installed application provider still takes precedence. Both the
connection and its certificate verifier use this selection.

The root build fingerprint includes this directory. Docker builds copy it,
and release inventories include its notices and upstream provenance rather
than treating it as first-party code. Upstream updates must reapply and review
this patch and refresh the recorded source identity; do not silently replace
the patched source with an unverified registry or Git snapshot.

The mysql_common dependency resolves to `../mysql_common`, whose manifest
uses the fixed zstd compression dependency chain. See its `PATCHES.md`.

The build script declares `build.rs` as its input instead of relying on Cargo's
implicit whole-package fingerprint. Its target OS and architecture outputs are
unchanged. This avoids rerunning the script and recompiling consumers because
of unrelated package files or fresh-checkout package fingerprints.
