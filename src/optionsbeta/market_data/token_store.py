"""Secure Webull session-token storage. Tokens are authentication secrets only.

The store never grants session, paper, or live authorization. Raw tokens are not
logged, placed on argv, written to the environment, or serialized into reports.
"""

from __future__ import annotations

import hashlib
import json
import sys
from dataclasses import dataclass
from typing import Protocol

SERVICE_NAME = "com.optionsbeta.webull.session-token"
TOKEN_STORE_VERSION = "webull_token_reuse_v4_20261231"


class TokenStoreError(RuntimeError):
    """Token store is unavailable, locked, or rejected the requested binding."""


@dataclass(frozen=True, slots=True)
class StoredToken:
    token: str
    status: str
    expires_at_ms: int | None
    environment: str
    binding: str


class TokenStore(Protocol):
    def load(self, *, environment: str, binding: str) -> StoredToken | None: ...
    def save(self, record: StoredToken) -> None: ...
    def clear(self, *, environment: str, binding: str) -> None: ...
    def available(self) -> bool: ...


def app_key_binding(app_key: str) -> str:
    if not app_key:
        raise TokenStoreError("token store binding requires an app key")
    return hashlib.sha256(app_key.encode("utf-8")).hexdigest()[:32]


def account_name(*, environment: str, binding: str) -> str:
    if environment not in {"sandbox", "production"} or not binding:
        raise TokenStoreError("token store account binding is invalid")
    return f"{environment}:{binding}"


class MemoryTokenStore:
    """Process-local store for tests and injected CI doubles. Not durable."""

    def __init__(self) -> None:
        self._records: dict[tuple[str, str], StoredToken] = {}

    def available(self) -> bool:
        return True

    def load(self, *, environment: str, binding: str) -> StoredToken | None:
        return self._records.get((environment, binding))

    def save(self, record: StoredToken) -> None:
        if record.status != "NORMAL" or not record.token:
            raise TokenStoreError("only a confirmed NORMAL token may be stored")
        self._records[(record.environment, record.binding)] = record

    def clear(self, *, environment: str, binding: str) -> None:
        self._records.pop((environment, binding), None)

    def dump_public(self) -> dict[str, object]:
        return {
            "backend": "memory",
            "version": TOKEN_STORE_VERSION,
            "entries": len(self._records),
        }


class UnavailableTokenStore:
    def available(self) -> bool:
        return False

    def load(self, *, environment: str, binding: str) -> StoredToken | None:
        raise TokenStoreError("token store is unavailable")

    def save(self, record: StoredToken) -> None:
        raise TokenStoreError("token store is unavailable")

    def clear(self, *, environment: str, binding: str) -> None:
        raise TokenStoreError("token store is unavailable")


class MacOSKeychainTokenStore:
    """macOS Keychain generic-password store via Security.framework, not the security CLI.

    The login Keychain must already be unlocked. Native SecItem calls are not
    cancellable. Authorization fails closed and does not restart while a prior
    Keychain worker is still running.
    """

    def __init__(self, *, service: str = SERVICE_NAME) -> None:
        self.service = service
        self._security = None
        self._core = None

    def available(self) -> bool:
        if sys.platform != "darwin":
            return False
        try:
            self._load()
        except TokenStoreError:
            return False
        return True

    def _load(self) -> None:
        if self._security is not None:
            return
        if sys.platform != "darwin":
            raise TokenStoreError("macOS Keychain is unavailable on this platform")
        import ctypes
        import ctypes.util

        security_path = ctypes.util.find_library("Security")
        core_path = ctypes.util.find_library("CoreFoundation")
        if not security_path or not core_path:
            raise TokenStoreError("macOS Keychain frameworks are unavailable")
        self._security = ctypes.cdll.LoadLibrary(security_path)
        self._core = ctypes.cdll.LoadLibrary(core_path)
        self._ctypes = ctypes
        self._core.CFRelease.argtypes = [ctypes.c_void_p]
        self._core.CFRelease.restype = None
        self._core.CFDictionaryCreate.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.c_long,
            ctypes.c_void_p,
            ctypes.c_void_p,
        ]
        self._core.CFDictionaryCreate.restype = ctypes.c_void_p
        self._core.CFDataGetLength.argtypes = [ctypes.c_void_p]
        self._core.CFDataGetLength.restype = ctypes.c_long
        self._core.CFDataGetBytePtr.argtypes = [ctypes.c_void_p]
        self._core.CFDataGetBytePtr.restype = ctypes.c_void_p
        self._security.SecItemCopyMatching.restype = ctypes.c_int32
        self._security.SecItemCopyMatching.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)]
        self._security.SecItemAdd.restype = ctypes.c_int32
        self._security.SecItemAdd.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
        self._security.SecItemDelete.restype = ctypes.c_int32
        self._security.SecItemDelete.argtypes = [ctypes.c_void_p]

    def _cf_string(self, value: str):
        ctypes = self._ctypes
        self._core.CFStringCreateWithCString.restype = ctypes.c_void_p
        self._core.CFStringCreateWithCString.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint32]
        pointer = self._core.CFStringCreateWithCString(None, value.encode("utf-8"), 0x08000100)
        if not pointer:
            raise TokenStoreError("Keychain string allocation failed")
        return pointer

    def _cf_data(self, value: bytes):
        ctypes = self._ctypes
        self._core.CFDataCreate.restype = ctypes.c_void_p
        self._core.CFDataCreate.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_long]
        pointer = self._core.CFDataCreate(None, value, len(value))
        if not pointer:
            raise TokenStoreError("Keychain data allocation failed")
        return pointer

    def _release(self, pointer) -> None:
        if pointer:
            self._core.CFRelease(pointer)

    def _constant(self, name: str):
        return ctypes_void_in_dll(self._security, name)

    def _cf_constant(self, name: str):
        return ctypes_void_in_dll(self._core, name)

    def _query(self, *, environment: str, binding: str, returning: bool):
        ctypes = self._ctypes
        cf_dict_create = self._core.CFDictionaryCreate
        cf_dict_create.restype = ctypes.c_void_p
        keys = (ctypes.c_void_p * 3)(
            self._constant("kSecClass"),
            self._constant("kSecAttrService"),
            self._constant("kSecAttrAccount"),
        )
        values = (ctypes.c_void_p * 3)(
            self._constant("kSecClassGenericPassword"),
            self._cf_string(self.service),
            self._cf_string(account_name(environment=environment, binding=binding)),
        )
        extra_keys = []
        extra_vals = []
        owned = [values[1], values[2]]
        if returning:
            extra_keys = [self._constant("kSecReturnData"), self._constant("kSecMatchLimit")]
            extra_vals = [self._cf_constant("kCFBooleanTrue"), self._constant("kSecMatchLimitOne")]
        all_keys = (ctypes.c_void_p * (3 + len(extra_keys)))(*keys, *extra_keys)
        all_vals = (ctypes.c_void_p * (3 + len(extra_vals)))(*values, *extra_vals)
        callbacks_k = ctypes.c_byte.in_dll(self._core, "kCFTypeDictionaryKeyCallBacks")
        callbacks_v = ctypes.c_byte.in_dll(self._core, "kCFTypeDictionaryValueCallBacks")
        query = cf_dict_create(
            None,
            all_keys,
            all_vals,
            3 + len(extra_keys),
            ctypes.byref(callbacks_k),
            ctypes.byref(callbacks_v),
        )
        if not query:
            for item in owned:
                self._release(item)
            raise TokenStoreError("Keychain query allocation failed")
        return query, owned

    def load(self, *, environment: str, binding: str) -> StoredToken | None:
        self._load()
        ctypes = self._ctypes
        query, owned = self._query(environment=environment, binding=binding, returning=True)
        result = ctypes.c_void_p()
        self._security.SecItemCopyMatching.restype = ctypes.c_int32
        self._security.SecItemCopyMatching.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)]
        status = self._security.SecItemCopyMatching(query, ctypes.byref(result))
        self._release(query)
        for item in owned:
            self._release(item)
        if status == -25300:  # errSecItemNotFound
            return None
        if status != 0:
            raise TokenStoreError("Keychain token read failed")
        length = self._core.CFDataGetLength(result)
        pointer = self._core.CFDataGetBytePtr(result)
        raw = ctypes.string_at(pointer, length)
        self._release(result)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TokenStoreError("Keychain token payload is malformed") from exc
        if payload.get("environment") != environment or payload.get("binding") != binding:
            self.clear(environment=environment, binding=binding)
            return None
        token = payload.get("token")
        if not isinstance(token, str) or not token or payload.get("status") != "NORMAL":
            self.clear(environment=environment, binding=binding)
            return None
        expires = payload.get("expires_at_ms")
        return StoredToken(
            token=token,
            status="NORMAL",
            expires_at_ms=None if expires is None else int(expires),
            environment=environment,
            binding=binding,
        )

    def save(self, record: StoredToken) -> None:
        if record.status != "NORMAL" or not record.token:
            raise TokenStoreError("only a confirmed NORMAL token may be stored")
        self._load()
        self.clear(environment=record.environment, binding=record.binding)
        ctypes = self._ctypes
        payload = json.dumps(
            {
                "token": record.token,
                "status": "NORMAL",
                "expires_at_ms": record.expires_at_ms,
                "environment": record.environment,
                "binding": record.binding,
                "version": TOKEN_STORE_VERSION,
            },
            separators=(",", ":"),
        ).encode("utf-8")
        keys = (ctypes.c_void_p * 4)(
            self._constant("kSecClass"),
            self._constant("kSecAttrService"),
            self._constant("kSecAttrAccount"),
            self._constant("kSecValueData"),
        )
        values = (ctypes.c_void_p * 4)(
            self._constant("kSecClassGenericPassword"),
            self._cf_string(self.service),
            self._cf_string(account_name(environment=record.environment, binding=record.binding)),
            self._cf_data(payload),
        )
        callbacks_k = ctypes.c_byte.in_dll(self._core, "kCFTypeDictionaryKeyCallBacks")
        callbacks_v = ctypes.c_byte.in_dll(self._core, "kCFTypeDictionaryValueCallBacks")
        item = self._core.CFDictionaryCreate(
            None, keys, values, 4, ctypes.byref(callbacks_k), ctypes.byref(callbacks_v)
        )
        self._security.SecItemAdd.restype = ctypes.c_int32
        self._security.SecItemAdd.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
        status = self._security.SecItemAdd(item, None)
        self._release(item)
        self._release(values[1])
        self._release(values[2])
        self._release(values[3])
        if status != 0:
            raise TokenStoreError("Keychain token write failed")

    def clear(self, *, environment: str, binding: str) -> None:
        self._load()
        query, owned = self._query(environment=environment, binding=binding, returning=False)
        self._security.SecItemDelete.restype = self._ctypes.c_int32
        self._security.SecItemDelete.argtypes = [self._ctypes.c_void_p]
        status = self._security.SecItemDelete(query)
        self._release(query)
        for item in owned:
            self._release(item)
        if status not in {0, -25300}:
            raise TokenStoreError("Keychain token delete failed")


def ctypes_void_in_dll(library, name: str):
    import ctypes

    return ctypes.c_void_p.in_dll(library, name)


def default_token_store() -> TokenStore:
    store = MacOSKeychainTokenStore()
    if store.available():
        return store
    return UnavailableTokenStore()
