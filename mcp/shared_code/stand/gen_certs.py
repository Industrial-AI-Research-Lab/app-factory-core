"""Self-signed certificate for the isolated stand's TLS servers, made in a container (no host openssl needed).

    python gen_certs.py <output directory> <network prefix, e.g. 93.184.218>

Valid 30 days for the gateway (.1), the S3 server (.10), the HTTPS CSV source (.15), the test client (.2, where the fault
proxies listen) and loopback; writes `public.crt` and `private.key`. Throwaway files: never commit or reuse them.
"""

import datetime
import ipaddress
import sys
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

HOST_PARTS = (1, 2, 10, 15)  # gateway, test client, S3 server, HTTPS CSV source


def make(prefix: str, days: int = 30) -> tuple[bytes, bytes]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "stand")])
    now = datetime.datetime.now(datetime.timezone.utc)
    names = [x509.IPAddress(ipaddress.ip_address(f"{prefix}.{part}")) for part in HOST_PARTS]
    names += [x509.IPAddress(ipaddress.ip_address("127.0.0.1")), x509.DNSName("localhost")]
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=days))
        .add_extension(x509.SubjectAlternativeName(names), critical=False)
        .sign(key, hashes.SHA256())
    )
    return (
        certificate.public_bytes(serialization.Encoding.PEM),
        key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()
        ),
    )


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    output, prefix = Path(argv[1]), argv[2]
    output.mkdir(parents=True, exist_ok=True)
    public, private = make(prefix)
    # The second pair of names is the one the S3 server looks for.
    for name, body in (
        ("public.crt", public), ("private.key", private), ("rustfs_cert.pem", public), ("rustfs_key.pem", private),
    ):
        (output / name).write_bytes(body)
        (output / name).chmod(0o644)  # container users must read the key; it is throwaway
    print(f"[STAND] certificate generated for {prefix}.0/24 in {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
