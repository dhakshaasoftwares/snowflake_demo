"""Build a CA bundle that trusts what Windows trusts, for networks that inspect HTTPS.

Corporate proxies (Zscaler, Netskope, ...) and antivirus "web shields" re-sign HTTPS traffic with their own
root certificate. Browsers trust it (it is in the Windows certificate store); Python, pip, dbt and Git Bash
curl do not, and fail with "unable to get local issuer certificate".

    python -m c360.ca_bundle            # writes ~/.c360/ca-bundle.pem and prints the env vars to set

The bundle = certifi's public roots + the Windows ROOT and CA stores. Point REQUESTS_CA_BUNDLE /
SSL_CERT_FILE / CURL_CA_BUNDLE at it. Nothing is downloaded; verification stays ON.
"""
from __future__ import annotations

import ssl
import sys
from pathlib import Path


def windows_store_pems() -> list[str]:
    if not hasattr(ssl, "enum_certificates"):  # only exists on Windows
        return []
    pems, seen = [], set()
    for store in ("ROOT", "CA"):
        for der, encoding, trust in ssl.enum_certificates(store):
            # trust is True (all purposes) or a set of OIDs; keep certs trusted for server authentication
            if encoding != "x509_asn" or not (trust is True or "1.3.6.1.5.5.7.3.1" in trust):
                continue
            if der in seen:
                continue
            seen.add(der)
            pems.append(ssl.DER_cert_to_PEM_cert(der))
    return pems


def build(out: Path | None = None) -> Path:
    import certifi

    out = out or Path.home() / ".c360" / "ca-bundle.pem"
    out.parent.mkdir(parents=True, exist_ok=True)
    extra = windows_store_pems()
    out.write_text(Path(certifi.where()).read_text() + "\n" + "".join(extra))
    print(f"wrote {out} ({len(extra)} certificates from the Windows store added to certifi's bundle)")
    if not extra and sys.platform == "win32":
        print("warning: no Windows store certificates found")
    print("\nAdd these lines to .env (then: set -a; source .env; set +a):")
    for var in ("REQUESTS_CA_BUNDLE", "SSL_CERT_FILE", "CURL_CA_BUNDLE"):
        print(f"{var}={out.as_posix()}")
    return out


if __name__ == "__main__":
    build(Path(sys.argv[1]) if len(sys.argv) > 1 else None)
