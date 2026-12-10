import re

# A presigned URL works for anyone until it expires, so it is removed from output
# that reaches API responses, snapshots and the UI. The match stops at whitespace or
# a quote to leave the rest of the command readable.
_SIGNED_URL_RE = re.compile(r"""https?://[^\s'"]*?[?&]X-Amz-[A-Za-z-]+=[^\s'"]*""")


def scrub_signed_urls(text: str) -> str:
    if not text:
        return text
    return _SIGNED_URL_RE.sub("<presigned-url-redacted>", text)
