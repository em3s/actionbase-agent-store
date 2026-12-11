"""Load and compare member-scoped credentials for the localhost demo."""

from base64 import b64decode
from hashlib import sha256
from hmac import compare_digest
import json
import os
import re
import stat


BASIC_CHALLENGE = 'Basic realm="Actionbase Agent Store", charset="UTF-8"'
MAX_FILE_BYTES = 64 * 1024
USERNAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
PASSWORD = re.compile(r"[A-Za-z0-9_-]{43,128}")
DUMMY_CREDENTIAL = (None, bytes(sha256().digest_size))


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Repeated tenant auth field.")
    return fields


class TenantAccess:
    def __init__(self, credentials):
        self._credentials = credentials

    @classmethod
    def from_file(cls, path, members):
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, "rb") as source:
                info = os.fstat(source.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                    raise ValueError("The tenant auth file must be a private regular file owned by the server user.")
                data = source.read(MAX_FILE_BYTES + 1)
        except OSError:
            raise ValueError("Could not open the private tenant auth file.") from None
        if len(data) > MAX_FILE_BYTES:
            raise ValueError("The tenant auth file exceeds its size limit.")
        try:
            settings = json.loads(data, object_pairs_hook=unique_fields)
        except (ValueError, RecursionError):
            raise ValueError("The tenant auth file must contain valid JSON with unique fields.") from None
        if not isinstance(settings, dict) or settings.keys() != {str(member) for member in members}:
            raise ValueError("The tenant auth file must define credentials for exactly the configured members.")

        passwords = set()
        credentials = {}
        for member, config in settings.items():
            if not isinstance(config, dict) or config.keys() != {"username", "password"}:
                raise ValueError("Each tenant auth entry must provide a username and password.")
            user, password = config["username"], config["password"]
            if (not isinstance(user, str) or USERNAME.fullmatch(user) is None
                    or not isinstance(password, str) or PASSWORD.fullmatch(password) is None):
                raise ValueError("Give each tenant a valid username and a generated URL-safe password of at least 43 characters.")
            username = user.encode("ascii")
            if username in credentials or password in passwords:
                raise ValueError("Tenant usernames and passwords must be distinct.")
            passwords.add(password)
            digest = sha256(username + b":" + password.encode("ascii")).digest()
            credentials[username] = (int(member), digest)
        return cls(credentials)

    def authenticated_member(self, headers):
        if len(headers) != 1 or len(headers[0]) > 512:
            return None
        parts = headers[0].split()
        if len(parts) != 2 or parts[0].lower() != "basic":
            return None
        try:
            credentials = b64decode(parts[1], validate=True)
        except ValueError:
            return None
        username, _, _ = credentials.partition(b":")
        member, expected = self._credentials.get(username, DUMMY_CREDENTIAL)
        return member if compare_digest(sha256(credentials).digest(), expected) else None
