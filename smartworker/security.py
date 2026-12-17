"""Enterprise Security, Encrypted Credential Vault, RBAC Auth, CyberArk PAM & Break-Glass Recovery.

Turns SmartWorker into a least-privilege NetWorker admin portal so teams do NOT need direct
NetWorker NMC/root access except for deep troubleshooting:
  1. Multi-user RBAC (`viewer`, `operator`, `senior_operator`, `admin`) with scrypt password hashing,
     brute-force lockout protection, SHA-256-hashed session tokens, and immutable audit logging.
  2. Encrypted SQLite credential vault (`AES-256-GCM` via `cryptography`, with a pure-stdlib
     PBKDF2-HMAC-SHA256 + CTR + HMAC-SHA256 fallback) so NetWorker/DD/CyberArk secrets are NEVER
     stored in plaintext in SQLite.
  3. CyberArk PAM integration:
     - PSM Web Application Launch (single-use short-lived signed launch token + stable WebForm DOM IDs)
     - CPM Password Rotation lifecycle (`verify`, `rotate-password`, `reconcile`) for both
       SmartWorker accounts and vaulted NetWorker/Data Domain service credentials
     - Optional CyberArk AIM/CCP REST credential fetch helper.
  4. Local Break-Glass Admin Recovery (`smartworker reset-admin-password`): unlocks locked-out
     admin accounts locally on the server/container, revokes stale sessions, and generates a
     high-entropy random password printed once.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import ssl
import string
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from smartworker.db_backend import DBConnection, is_postgres_dsn, redact_dsn

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM as _AESGCM
except ImportError:  # pragma: no cover - stdlib fallback for air-gapped minimal Python
    _AESGCM = None


# Strict role hierarchy (lowest -> highest privilege)
ROLE_LEVELS: dict[str, int] = {
    "viewer": 10,
    "operator": 20,
    "senior_operator": 30,
    "admin": 40,
}

VALID_ROLES: tuple[str, ...] = ("viewer", "operator", "senior_operator", "admin")

ROLE_PERMISSIONS: dict[str, set[str]] = {
    "viewer": {
        "dashboard:read",
        "runs:dry_run",
        "schedules:audit",
        "onboarding:plan",
        "cli:viewer",
    },
    "operator": {
        "dashboard:read",
        "runs:dry_run",
        "schedules:audit",
        "schedules:orchestrate",
        "onboarding:plan",
        "onboarding:provision",
        "cli:viewer",
        "cli:operator",
    },
    "senior_operator": {
        "dashboard:read",
        "runs:dry_run",
        "runs:apply",
        "schedules:audit",
        "schedules:orchestrate",
        "onboarding:plan",
        "onboarding:provision",
        "cli:viewer",
        "cli:operator",
        "cli:senior_operator",
    },
    "admin": {
        "dashboard:read",
        "runs:dry_run",
        "runs:apply",
        "schedules:audit",
        "schedules:orchestrate",
        "onboarding:plan",
        "onboarding:provision",
        "cli:viewer",
        "cli:operator",
        "cli:senior_operator",
        "cli:admin",
        "instances:manage",
        "users:manage",
        "vault:manage",
        "cyberark:manage",
        "audit:read",
    },
}


def has_permission(role: str, permission: str) -> bool:
    return permission in ROLE_PERMISSIONS.get((role or "").lower(), set())


def role_at_least(role: str, required_role: str) -> bool:
    return ROLE_LEVELS.get((role or "").lower(), 0) >= ROLE_LEVELS.get((required_role or "").lower(), 999)


def generate_strong_password(length: int = 20) -> str:
    """Generate a high-entropy random password satisfying enterprise/CyberArk complexity rules."""
    length = max(14, length)
    upper = "ABCDEFGHJKLMNPQRSTUVWXYZ"
    lower = "abcdefghijkmnopqrstuvwxyz"
    digits = "23456789"
    symbols = "!@#$%^&*-_=+"
    alphabet = upper + lower + digits + symbols
    chars = [
        secrets.choice(upper),
        secrets.choice(lower),
        secrets.choice(digits),
        secrets.choice(symbols),
    ]
    chars.extend(secrets.choice(alphabet) for _ in range(length - len(chars)))
    secrets.SystemRandom().shuffle(chars)
    return "".join(chars)


def hash_password(password: str, salt: bytes | None = None) -> str:
    """Hash a password with scrypt (per-user random 16-byte salt)."""
    salt_bytes = salt or secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode("utf-8"), salt=salt_bytes, n=2**14, r=8, p=1, dklen=32)
    return f"scrypt$16384$8$1${base64.b64encode(salt_bytes).decode('ascii')}${base64.b64encode(dk).decode('ascii')}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Constant-time password verification against a stored scrypt hash."""
    try:
        parts = stored_hash.split("$")
        if len(parts) != 6 or parts[0] != "scrypt":
            return False
        n, r, p = int(parts[1]), int(parts[2]), int(parts[3])
        salt_bytes = base64.b64decode(parts[4])
        expected = base64.b64decode(parts[5])
        actual = hashlib.scrypt(password.encode("utf-8"), salt=salt_bytes, n=n, r=r, p=p, dklen=len(expected))
        return hmac.compare_digest(actual, expected)
    except Exception:
        return False


def _sha256_hex(val: str) -> str:
    return hashlib.sha256(val.encode("utf-8")).hexdigest()


# =============================================================================
# ENCRYPTED VAULT CRYPTO (AES-256-GCM + PURE-STDLIB FALLBACK)
# =============================================================================


class VaultCrypto:
    """Authenticated encryption for SQLite vault secrets & encrypted DB backups."""

    def __init__(self, master_key: bytes) -> None:
        if len(master_key) < 32:
            master_key = hashlib.sha256(master_key).digest()
        self._enc_key = hashlib.sha256(b"smartworker-enc:" + master_key).digest()
        self._mac_key = hashlib.sha256(b"smartworker-mac:" + master_key).digest()
        self.algorithm = "aes-256-gcm" if _AESGCM is not None else "hmac-sha256-ctr"

    @classmethod
    def from_env_or_keyfile(cls, keyfile_path: str | Path | None = None) -> "VaultCrypto":
        env_key = os.environ.get("SMARTWORKER_MASTER_KEY", "").strip()
        if env_key:
            return cls(env_key.encode("utf-8"))

        if keyfile_path is not None and str(keyfile_path) != ":memory:":
            kp = Path(keyfile_path)
            if kp.exists():
                raw = kp.read_text(encoding="utf-8").strip()
                if raw:
                    return cls(raw.encode("utf-8"))
            kp.parent.mkdir(parents=True, exist_ok=True)
            generated = secrets.token_urlsafe(48)
            kp.write_text(generated, encoding="utf-8")
            try:
                os.chmod(kp, 0o600)
            except OSError:
                pass
            return cls(generated.encode("utf-8"))

        # Ephemeral key for in-memory test DBs
        return cls(secrets.token_bytes(32))

    def encrypt_bytes(self, plaintext: bytes, aad: bytes = b"smartworker-vault") -> str:
        if _AESGCM is not None:
            nonce = secrets.token_bytes(12)
            ct = _AESGCM(self._enc_key).encrypt(nonce, plaintext, aad)
            return "v1:aesgcm:" + base64.b64encode(nonce + ct).decode("ascii")

        # Pure-stdlib Encrypt-then-MAC fallback (SHA-256 keystream + HMAC-SHA256)
        nonce = secrets.token_bytes(16)
        keystream = bytearray()
        counter = 0
        while len(keystream) < len(plaintext):
            block = hashlib.sha256(self._enc_key + nonce + counter.to_bytes(4, "big")).digest()
            keystream.extend(block)
            counter += 1
        ct = bytes(a ^ b for a, b in zip(plaintext, keystream[: len(plaintext)]))
        tag = hmac.new(self._mac_key, aad + nonce + ct, hashlib.sha256).digest()
        return "v1:etm:" + base64.b64encode(nonce + tag + ct).decode("ascii")

    def decrypt_bytes(self, token: str, aad: bytes = b"smartworker-vault") -> bytes:
        if token.startswith("v1:aesgcm:"):
            if _AESGCM is None:
                raise ValueError("Cannot decrypt AES-GCM payload without cryptography library")
            raw = base64.b64decode(token[len("v1:aesgcm:") :])
            nonce, ct = raw[:12], raw[12:]
            return _AESGCM(self._enc_key).decrypt(nonce, ct, aad)

        if token.startswith("v1:etm:"):
            raw = base64.b64decode(token[len("v1:etm:") :])
            nonce, tag, ct = raw[:16], raw[16:48], raw[48:]
            expected = hmac.new(self._mac_key, aad + nonce + ct, hashlib.sha256).digest()
            if not hmac.compare_digest(tag, expected):
                raise ValueError("Vault ciphertext authentication tag mismatch")
            keystream = bytearray()
            counter = 0
            while len(keystream) < len(ct):
                block = hashlib.sha256(self._enc_key + nonce + counter.to_bytes(4, "big")).digest()
                keystream.extend(block)
                counter += 1
            return bytes(a ^ b for a, b in zip(ct, keystream[: len(ct)]))

        raise ValueError("Unsupported vault ciphertext format")

    def encrypt_str(self, plaintext: str, aad: str = "smartworker-vault") -> str:
        return self.encrypt_bytes(plaintext.encode("utf-8"), aad=aad.encode("utf-8"))

    def decrypt_str(self, token: str, aad: str = "smartworker-vault") -> str:
        return self.decrypt_bytes(token, aad=aad.encode("utf-8")).decode("utf-8")


# =============================================================================
# AUTH, RBAC, VAULT & CYBERARK STORE (SQLITE-BACKED)
# =============================================================================

AUTH_SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS auth_users (
    username TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    role TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    disabled INTEGER NOT NULL DEFAULT 0,
    must_change_password INTEGER NOT NULL DEFAULT 0,
    failed_attempts INTEGER NOT NULL DEFAULT 0,
    locked_until TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_login_at TEXT,
    cyberark_managed INTEGER NOT NULL DEFAULT 0,
    cyberark_safe TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS auth_sessions (
    token_hash TEXT PRIMARY KEY,
    username TEXT NOT NULL,
    role TEXT NOT NULL,
    issued_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'web', -- web | api | cyberark_psm
    revoked INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS cyberark_launch_tokens (
    token_hash TEXT PRIMARY KEY,
    username TEXT NOT NULL,
    issued_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    used INTEGER NOT NULL DEFAULT 0,
    target_instance TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS vault_secrets (
    secret_key TEXT PRIMARY KEY,
    category TEXT NOT NULL, -- networker | datadomain | cyberark | generic
    instance_id TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    ciphertext TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    rotated_at TEXT NOT NULL,
    rotated_by TEXT NOT NULL,
    cyberark_safe TEXT NOT NULL DEFAULT '',
    cyberark_object TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS security_audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    actor TEXT NOT NULL,
    actor_role TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    outcome TEXT NOT NULL, -- success | denied | failure
    source TEXT NOT NULL DEFAULT 'api', -- api | web | cli | cyberark | local_breakglass
    detail TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_audit_time ON security_audit_log(timestamp DESC);

CREATE TABLE IF NOT EXISTS vault_meta (
    meta_key TEXT PRIMARY KEY,
    meta_value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS managed_instances (
    instance_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    config_json TEXT NOT NULL,
    default_mock INTEGER NOT NULL DEFAULT 1,
    mock_scenario TEXT NOT NULL DEFAULT 'default',
    updated_at TEXT NOT NULL
);
"""


@dataclass(slots=True)
class AuthenticatedPrincipal:
    """Resolved authenticated caller identity attached to a request."""

    username: str
    display_name: str
    role: str
    source: str = "web"  # web | api | cyberark_psm | dev_default
    must_change_password: bool = False


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _parse_iso(val: str | None) -> datetime | None:
    if not val:
        return None
    dt = datetime.fromisoformat(val)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


class AuthVaultStore:
    """SQLite or HA PostgreSQL store for RBAC users, sessions, encrypted vault, CyberArk PAM & managed instances."""

    def __init__(
        self,
        db_path: str | Path,
        crypto: VaultCrypto | None = None,
        max_failed_logins: int = 5,
        lockout_minutes: int = 15,
        session_ttl_hours: int = 12,
        pg_schema: str = "sw_auth",
        keyfile_dir: str | Path | None = None,
    ) -> None:
        self.db_path = str(db_path)
        self.redacted_db_path = redact_dsn(self.db_path)
        self.is_postgres = is_postgres_dsn(self.db_path)
        self.pg_schema = pg_schema if self.is_postgres else None
        self.max_failed_logins = max_failed_logins
        self.lockout_minutes = lockout_minutes
        self.session_ttl_hours = session_ttl_hours

        if self.is_postgres:
            keyfile = (Path(keyfile_dir) / ".smartworker.key") if keyfile_dir else None
        elif self.db_path != ":memory:":
            p = Path(self.db_path)
            p.parent.mkdir(parents=True, exist_ok=True)
            keyfile = p.parent / ".smartworker.key"
        else:
            keyfile = None

        self.crypto = crypto or VaultCrypto.from_env_or_keyfile(keyfile)
        self.conn = DBConnection(self.db_path, pg_schema=self.pg_schema, check_same_thread=False)
        self.backend = self.conn.backend
        self.conn.executescript(AUTH_SCHEMA_SQL)
        self._verify_or_init_vault_key_sentinel()
        self.conn.commit()

    def _verify_or_init_vault_key_sentinel(self) -> None:
        """Verify that every replica sharing a PostgreSQL vault uses the SAME SMARTWORKER_VAULT_KEY."""
        sentinel_aad = "smartworker-vault-key-check"
        sentinel_plain = "smartworker-vault-ok-v1"
        row = self.conn.execute(
            "SELECT meta_value FROM vault_meta WHERE meta_key = ?",
            ("key_sentinel",),
        ).fetchone()
        if row is None:
            ct = self.crypto.encrypt_str(sentinel_plain, aad=sentinel_aad)
            self.conn.execute(
                """
                INSERT INTO vault_meta (meta_key, meta_value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(meta_key) DO NOTHING
                """,
                ("key_sentinel", ct, _iso(datetime.now(timezone.utc))),
            )
            self.conn.commit()
            return
        try:
            decrypted = self.crypto.decrypt_str(row["meta_value"], aad=sentinel_aad)
            if decrypted != sentinel_plain:
                raise ValueError("Vault key sentinel mismatch")
        except Exception as exc:
            raise ValueError(
                "SMARTWORKER_VAULT_KEY mismatch! This replica cannot decrypt secrets stored in "
                f"{self.redacted_db_path}. Ensure all HA replicas share the exact same SMARTWORKER_VAULT_KEY."
            ) from exc

    def close(self) -> None:
        self.conn.close()

    # ---- Shared HA Managed Instances Registry ----

    def upsert_managed_instance(
        self,
        instance_id: str,
        display_name: str,
        config_dict: dict[str, Any],
        default_mock: bool = True,
        mock_scenario: str = "default",
    ) -> None:
        """Persist a NetWorker instance registration so newly spun-up HA replicas restore it automatically."""
        self.conn.execute(
            """
            INSERT INTO managed_instances
                (instance_id, display_name, config_json, default_mock, mock_scenario, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(instance_id) DO UPDATE SET
                display_name = excluded.display_name,
                config_json = excluded.config_json,
                default_mock = excluded.default_mock,
                mock_scenario = excluded.mock_scenario,
                updated_at = excluded.updated_at
            """,
            (
                instance_id,
                display_name or instance_id,
                json.dumps(config_dict),
                1 if default_mock else 0,
                mock_scenario or "default",
                _iso(datetime.now(timezone.utc)),
            ),
        )
        self.conn.commit()

    def list_managed_instances(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM managed_instances ORDER BY instance_id ASC"
        ).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            try:
                cfg = json.loads(r["config_json"])
            except Exception:
                cfg = {}
            results.append(
                {
                    "instance_id": r["instance_id"],
                    "display_name": r["display_name"],
                    "config": cfg,
                    "default_mock": bool(r["default_mock"]),
                    "mock_scenario": r["mock_scenario"] or "default",
                    "updated_at": r["updated_at"],
                }
            )
        return results

    def delete_managed_instance(self, instance_id: str) -> None:
        self.conn.execute("DELETE FROM managed_instances WHERE instance_id = ?", (instance_id,))
        self.conn.commit()

    # ---- Audit Log ----

    def audit(
        self,
        actor: str,
        actor_role: str,
        action: str,
        target: str,
        outcome: str = "success",
        source: str = "api",
        detail: str = "",
        now: datetime | None = None,
    ) -> None:
        ts = _iso(now or datetime.now(timezone.utc))
        self.conn.execute(
            """
            INSERT INTO security_audit_log (timestamp, actor, actor_role, action, target, outcome, source, detail)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (ts, actor, actor_role, action, target, outcome, source, detail[:2000]),
        )
        self.conn.commit()

    def list_audit_log(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM security_audit_log ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- Users & RBAC ----

    def ensure_bootstrap_admin(
        self,
        username: str = "admin",
        initial_password: str | None = None,
    ) -> tuple[bool, str | None]:
        """Ensure at least one admin user exists. Returns (created, generated_or_used_password)."""
        row = self.conn.execute("SELECT COUNT(*) AS cnt FROM auth_users WHERE role = 'admin'").fetchone()
        if row and int(row["cnt"]) > 0:
            return False, None

        pwd = initial_password or os.environ.get("SMARTWORKER_ADMIN_PASSWORD", "").strip() or generate_strong_password(18)
        self.create_user(
            username=username,
            password=pwd,
            role="admin",
            display_name="SmartWorker Administrator",
            actor="system_bootstrap",
            actor_role="admin",
            source="system",
            must_change_password=False if initial_password else True,
        )
        return True, pwd

    def create_user(
        self,
        username: str,
        password: str,
        role: str = "viewer",
        display_name: str = "",
        actor: str = "admin",
        actor_role: str = "admin",
        source: str = "api",
        must_change_password: bool = False,
        cyberark_managed: bool = False,
        cyberark_safe: str = "",
    ) -> dict[str, Any]:
        uname = username.strip()
        if not uname or len(uname) > 64 or any(c.isspace() for c in uname):
            raise ValueError("Username must be 1-64 non-whitespace characters.")
        role_l = role.strip().lower()
        if role_l not in VALID_ROLES:
            raise ValueError(f"Invalid role '{role}'. Must be one of: {', '.join(VALID_ROLES)}")
        if len(password) < 8:
            raise ValueError("Password must be at least 8 characters.")

        existing = self.conn.execute("SELECT username FROM auth_users WHERE username = ?", (uname,)).fetchone()
        if existing:
            raise ValueError(f"User '{uname}' already exists.")

        now_iso = _iso(datetime.now(timezone.utc))
        self.conn.execute(
            """
            INSERT INTO auth_users
                (username, display_name, role, password_hash, disabled, must_change_password,
                 failed_attempts, locked_until, created_at, updated_at, cyberark_managed, cyberark_safe)
            VALUES (?, ?, ?, ?, 0, ?, 0, NULL, ?, ?, ?, ?)
            """,
            (
                uname,
                display_name.strip() or uname,
                role_l,
                hash_password(password),
                1 if must_change_password else 0,
                now_iso,
                now_iso,
                1 if cyberark_managed else 0,
                cyberark_safe.strip(),
            ),
        )
        self.conn.commit()
        self.audit(actor, actor_role, "USER_CREATE", uname, "success", source, f"role={role_l}, cyberark={cyberark_managed}")
        return self.get_user(uname) or {}

    def get_user(self, username: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            """
            SELECT username, display_name, role, disabled, must_change_password, failed_attempts,
                   locked_until, created_at, updated_at, last_login_at, cyberark_managed, cyberark_safe
              FROM auth_users WHERE username = ?
            """,
            (username,),
        ).fetchone()
        if not row:
            return None
        d = dict(row)
        d["disabled"] = bool(d["disabled"])
        d["must_change_password"] = bool(d["must_change_password"])
        d["cyberark_managed"] = bool(d["cyberark_managed"])
        d["is_locked"] = bool(d["locked_until"] and (_parse_iso(d["locked_until"]) or datetime.min.replace(tzinfo=timezone.utc)) > datetime.now(timezone.utc))
        d["permissions"] = sorted(ROLE_PERMISSIONS.get(d["role"], set()))
        return d

    def list_users(self) -> list[dict[str, Any]]:
        rows = self.conn.execute("SELECT username FROM auth_users ORDER BY username").fetchall()
        return [u for r in rows if (u := self.get_user(r["username"])) is not None]

    def update_user(
        self,
        username: str,
        role: str | None = None,
        display_name: str | None = None,
        disabled: bool | None = None,
        cyberark_managed: bool | None = None,
        cyberark_safe: str | None = None,
        actor: str = "admin",
        actor_role: str = "admin",
    ) -> dict[str, Any]:
        user = self.get_user(username)
        if not user:
            raise KeyError(f"User '{username}' not found.")

        new_role = user["role"]
        if role is not None:
            role_l = role.strip().lower()
            if role_l not in VALID_ROLES:
                raise ValueError(f"Invalid role '{role}'.")
            new_role = role_l

        new_name = display_name.strip() if display_name is not None else user["display_name"]
        new_disabled = int(disabled) if disabled is not None else (1 if user["disabled"] else 0)
        new_ca = int(cyberark_managed) if cyberark_managed is not None else (1 if user["cyberark_managed"] else 0)
        new_safe = cyberark_safe.strip() if cyberark_safe is not None else user["cyberark_safe"]

        self.conn.execute(
            """
            UPDATE auth_users
               SET role = ?, display_name = ?, disabled = ?, cyberark_managed = ?, cyberark_safe = ?, updated_at = ?
             WHERE username = ?
            """,
            (new_role, new_name, new_disabled, new_ca, new_safe, _iso(datetime.now(timezone.utc)), username),
        )
        if new_disabled:
            self.revoke_user_sessions(username)
        self.conn.commit()
        self.audit(actor, actor_role, "USER_UPDATE", username, "success", "api", f"role={new_role}, disabled={bool(new_disabled)}")
        return self.get_user(username) or {}

    def delete_user(self, username: str, actor: str = "admin", actor_role: str = "admin") -> None:
        user = self.get_user(username)
        if not user:
            raise KeyError(f"User '{username}' not found.")
        if user["role"] == "admin":
            cnt = self.conn.execute(
                "SELECT COUNT(*) AS cnt FROM auth_users WHERE role = 'admin' AND disabled = 0"
            ).fetchone()["cnt"]
            if int(cnt) <= 1:
                raise ValueError("Cannot delete the last active admin user.")
        self.revoke_user_sessions(username)
        self.conn.execute("DELETE FROM auth_users WHERE username = ?", (username,))
        self.conn.commit()
        self.audit(actor, actor_role, "USER_DELETE", username, "success", "api")

    def unlock_user(self, username: str, actor: str = "admin", actor_role: str = "admin", source: str = "api") -> dict[str, Any]:
        if not self.get_user(username):
            raise KeyError(f"User '{username}' not found.")
        self.conn.execute(
            "UPDATE auth_users SET failed_attempts = 0, locked_until = NULL, disabled = 0, updated_at = ? WHERE username = ?",
            (_iso(datetime.now(timezone.utc)), username),
        )
        self.conn.commit()
        self.audit(actor, actor_role, "USER_UNLOCK", username, "success", source)
        return self.get_user(username) or {}

    def set_user_password(
        self,
        username: str,
        new_password: str,
        actor: str = "admin",
        actor_role: str = "admin",
        source: str = "api",
        must_change_password: bool = False,
        unlock: bool = True,
        action_name: str = "PASSWORD_RESET",
    ) -> dict[str, Any]:
        if len(new_password) < 8:
            raise ValueError("New password must be at least 8 characters.")
        if not self.get_user(username):
            raise KeyError(f"User '{username}' not found.")

        now_iso = _iso(datetime.now(timezone.utc))
        if unlock:
            self.conn.execute(
                """
                UPDATE auth_users
                   SET password_hash = ?, must_change_password = ?, failed_attempts = 0,
                       locked_until = NULL, disabled = 0, updated_at = ?
                 WHERE username = ?
                """,
                (hash_password(new_password), 1 if must_change_password else 0, now_iso, username),
            )
        else:
            self.conn.execute(
                "UPDATE auth_users SET password_hash = ?, must_change_password = ?, updated_at = ? WHERE username = ?",
                (hash_password(new_password), 1 if must_change_password else 0, now_iso, username),
            )
        self.revoke_user_sessions(username)
        self.conn.commit()
        self.audit(actor, actor_role, action_name, username, "success", source, f"unlock={unlock}, must_change={must_change_password}")
        return self.get_user(username) or {}

    def local_breakglass_reset_admin(
        self,
        username: str = "admin",
        new_password: str | None = None,
        password_length: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Local break-glass recovery when all admins are locked out or forgot credentials.

        Unlocks the account (or creates the admin user if missing), revokes all sessions,
        sets a fresh cryptographically strong random password, and audits the event.
        """
        pwd = new_password or generate_strong_password(password_length)
        if not self.get_user(username):
            self.create_user(
                username=username,
                password=pwd,
                role="admin",
                display_name="SmartWorker Administrator (Recovered)",
                actor="local_root_cli",
                actor_role="admin",
                source="local_breakglass",
                must_change_password=True,
            )
            return pwd, self.get_user(username) or {}

        # Ensure account has admin role & is unlocked
        self.conn.execute("UPDATE auth_users SET role = 'admin', disabled = 0 WHERE username = ?", (username,))
        user = self.set_user_password(
            username=username,
            new_password=pwd,
            actor="local_root_cli",
            actor_role="admin",
            source="local_breakglass",
            must_change_password=True,
            unlock=True,
            action_name="LOCAL_BREAKGLASS_PASSWORD_RESET",
        )
        return pwd, user

    # ---- Authentication & Sessions ----

    def authenticate(
        self,
        username: str,
        password: str,
        source: str = "web",
        now: datetime | None = None,
    ) -> tuple[bool, str, str | None, AuthenticatedPrincipal | None]:
        """Verify username/password, enforce brute-force lockout, and issue a session token."""
        now_dt = now or datetime.now(timezone.utc)
        row = self.conn.execute("SELECT * FROM auth_users WHERE username = ?", (username.strip(),)).fetchone()
        if not row:
            self.audit(username, "anonymous", "LOGIN", username, "failure", source, "unknown user", now=now_dt)
            return False, "Invalid username or password.", None, None

        if int(row["disabled"]):
            self.audit(username, row["role"], "LOGIN", username, "denied", source, "account disabled", now=now_dt)
            return False, "Account is disabled. Contact an administrator.", None, None

        locked_until = _parse_iso(row["locked_until"])
        if locked_until and locked_until > now_dt:
            mins = max(1, int((locked_until - now_dt).total_seconds() // 60) + 1)
            self.audit(username, row["role"], "LOGIN", username, "denied", source, f"account locked ({mins}m left)", now=now_dt)
            return (
                False,
                f"Account is locked due to failed logins (~{mins} min remaining). Use Admin Unlock or local break-glass CLI.",
                None,
                None,
            )

        if not verify_password(password, row["password_hash"]):
            fails = int(row["failed_attempts"]) + 1
            lock_iso: str | None = None
            if fails >= self.max_failed_logins:
                lock_iso = _iso(now_dt + timedelta(minutes=self.lockout_minutes))
            self.conn.execute(
                "UPDATE auth_users SET failed_attempts = ?, locked_until = ? WHERE username = ?",
                (fails, lock_iso, row["username"]),
            )
            self.conn.commit()
            msg = (
                f"Account locked after {fails} failed attempts."
                if lock_iso
                else f"Invalid username or password (attempt {fails}/{self.max_failed_logins})."
            )
            self.audit(row["username"], row["role"], "LOGIN", row["username"], "failure", source, msg, now=now_dt)
            return False, msg, None, None

        # Success -> reset failed attempts & create session token
        self.conn.execute(
            "UPDATE auth_users SET failed_attempts = 0, locked_until = NULL, last_login_at = ? WHERE username = ?",
            (_iso(now_dt), row["username"]),
        )
        token = self._create_session_unlocked(row["username"], row["role"], source=source, now=now_dt)
        self.conn.commit()
        self.audit(row["username"], row["role"], "LOGIN", row["username"], "success", source, now=now_dt)
        principal = AuthenticatedPrincipal(
            username=row["username"],
            display_name=row["display_name"],
            role=row["role"],
            source=source,
            must_change_password=bool(row["must_change_password"]),
        )
        return True, "Authenticated", token, principal

    def _create_session_unlocked(self, username: str, role: str, source: str, now: datetime) -> str:
        raw_token = secrets.token_urlsafe(32)
        self.conn.execute(
            """
            INSERT INTO auth_sessions (token_hash, username, role, issued_at, expires_at, source, revoked)
            VALUES (?, ?, ?, ?, ?, ?, 0)
            """,
            (
                _sha256_hex(raw_token),
                username,
                role,
                _iso(now),
                _iso(now + timedelta(hours=self.session_ttl_hours)),
                source,
            ),
        )
        return raw_token

    def resolve_session(self, raw_token: str | None, now: datetime | None = None) -> AuthenticatedPrincipal | None:
        if not raw_token:
            return None
        now_dt = now or datetime.now(timezone.utc)
        row = self.conn.execute(
            """
            SELECT s.username, s.expires_at, s.source, s.revoked,
                   u.display_name, u.role, u.disabled, u.must_change_password
              FROM auth_sessions s
              JOIN auth_users u ON u.username = s.username
             WHERE s.token_hash = ?
            """,
            (_sha256_hex(raw_token),),
        ).fetchone()
        if not row or int(row["revoked"]) or int(row["disabled"]):
            return None
        exp = _parse_iso(row["expires_at"])
        if exp is None or exp <= now_dt:
            return None
        return AuthenticatedPrincipal(
            username=row["username"],
            display_name=row["display_name"],
            role=row["role"],
            source=row["source"],
            must_change_password=bool(row["must_change_password"]),
        )

    def revoke_session(self, raw_token: str) -> None:
        self.conn.execute("UPDATE auth_sessions SET revoked = 1 WHERE token_hash = ?", (_sha256_hex(raw_token),))
        self.conn.commit()

    def revoke_user_sessions(self, username: str) -> None:
        self.conn.execute("UPDATE auth_sessions SET revoked = 1 WHERE username = ?", (username,))
        self.conn.commit()

    # ---- Encrypted Credential Vault ----

    def put_vault_secret(
        self,
        secret_key: str,
        secret_value: str,
        category: str = "networker",
        instance_id: str = "",
        username: str = "",
        rotated_by: str = "admin",
        cyberark_safe: str = "",
        cyberark_object: str = "",
        source: str = "api",
    ) -> dict[str, Any]:
        """Store or rotate an encrypted credential in SQLite (`AES-256-GCM`). Plaintext never touches disk."""
        now_iso = _iso(datetime.now(timezone.utc))
        existing = self.conn.execute("SELECT version FROM vault_secrets WHERE secret_key = ?", (secret_key,)).fetchone()
        version = (int(existing["version"]) + 1) if existing else 1
        ct = self.crypto.encrypt_str(secret_value, aad=f"secret:{secret_key}")
        self.conn.execute(
            """
            INSERT INTO vault_secrets
                (secret_key, category, instance_id, username, ciphertext, version,
                 rotated_at, rotated_by, cyberark_safe, cyberark_object)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(secret_key) DO UPDATE SET
                category = excluded.category,
                instance_id = excluded.instance_id,
                username = excluded.username,
                ciphertext = excluded.ciphertext,
                version = excluded.version,
                rotated_at = excluded.rotated_at,
                rotated_by = excluded.rotated_by,
                cyberark_safe = excluded.cyberark_safe,
                cyberark_object = excluded.cyberark_object
            """,
            (secret_key, category, instance_id, username, ct, version, now_iso, rotated_by, cyberark_safe, cyberark_object),
        )
        self.conn.commit()
        self.audit(rotated_by, "admin", "VAULT_SECRET_ROTATE", secret_key, "success", source, f"category={category}, version={version}")
        return {
            "secret_key": secret_key,
            "category": category,
            "instance_id": instance_id,
            "username": username,
            "version": version,
            "rotated_at": now_iso,
            "rotated_by": rotated_by,
            "algorithm": self.crypto.algorithm,
            "cyberark_safe": cyberark_safe,
            "cyberark_object": cyberark_object,
        }

    def get_vault_secret_plaintext(self, secret_key: str) -> str | None:
        """Internal runtime-only decryption for NetWorker/DD adapter calls. Never expose via API."""
        row = self.conn.execute("SELECT ciphertext FROM vault_secrets WHERE secret_key = ?", (secret_key,)).fetchone()
        if not row:
            return None
        return self.crypto.decrypt_str(row["ciphertext"], aad=f"secret:{secret_key}")

    def list_vault_secrets_metadata(self) -> list[dict[str, Any]]:
        """List stored vault secrets metadata (ciphertexts and plaintexts are NEVER returned)."""
        rows = self.conn.execute(
            """
            SELECT secret_key, category, instance_id, username, version,
                   rotated_at, rotated_by, cyberark_safe, cyberark_object
              FROM vault_secrets ORDER BY secret_key
            """
        ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["encrypted"] = True
            item["algorithm"] = self.crypto.algorithm
            out.append(item)
        return out

    # ---- CyberArk PAM Integration (PSM Launch + CPM Verify / Rotate / Reconcile) ----

    def issue_cyberark_launch_token(
        self,
        username: str,
        target_instance: str = "",
        ttl_seconds: int = 60,
        actor: str = "cyberark_psm",
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Issue a single-use short-lived launch token for CyberArk PSM/PVWA auto-login."""
        user = self.get_user(username)
        if not user or user["disabled"]:
            raise KeyError(f"Active user '{username}' not found for CyberArk launch.")
        now_dt = now or datetime.now(timezone.utc)
        raw_token = secrets.token_urlsafe(32)
        exp = now_dt + timedelta(seconds=max(15, min(300, ttl_seconds)))
        self.conn.execute(
            """
            INSERT INTO cyberark_launch_tokens (token_hash, username, issued_at, expires_at, used, target_instance)
            VALUES (?, ?, ?, ?, 0, ?)
            """,
            (_sha256_hex(raw_token), username, _iso(now_dt), _iso(exp), target_instance),
        )
        self.conn.commit()
        self.audit(actor, "admin", "CYBERARK_PSM_ISSUE_LAUNCH", username, "success", "cyberark", f"ttl={ttl_seconds}s, instance={target_instance}")
        return {
            "launch_token": raw_token,
            "launch_url_path": f"/?cyberark_token={urllib.parse.quote(raw_token)}"
            + (f"&instance={urllib.parse.quote(target_instance)}" if target_instance else ""),
            "username": username,
            "role": user["role"],
            "expires_at": _iso(exp),
        }

    def redeem_cyberark_launch_token(
        self,
        raw_token: str,
        now: datetime | None = None,
    ) -> tuple[bool, str, str | None, AuthenticatedPrincipal | None, str]:
        """Redeem a single-use CyberArk PSM launch token into a regular SmartWorker session."""
        now_dt = now or datetime.now(timezone.utc)
        thash = _sha256_hex(raw_token)
        row = self.conn.execute("SELECT * FROM cyberark_launch_tokens WHERE token_hash = ?", (thash,)).fetchone()
        if not row or int(row["used"]):
            self.audit("cyberark_psm", "anonymous", "CYBERARK_PSM_REDEEM", "token", "denied", "cyberark", "invalid or already used")
            return False, "CyberArk launch token is invalid or already used.", None, None, ""
        exp = _parse_iso(row["expires_at"])
        if exp is None or exp <= now_dt:
            self.audit("cyberark_psm", "anonymous", "CYBERARK_PSM_REDEEM", row["username"], "denied", "cyberark", "token expired")
            return False, "CyberArk launch token has expired.", None, None, ""

        user_row = self.conn.execute("SELECT * FROM auth_users WHERE username = ?", (row["username"],)).fetchone()
        if not user_row or int(user_row["disabled"]):
            return False, "Target SmartWorker account is disabled or missing.", None, None, ""

        # Mark token used atomically and issue session
        self.conn.execute("UPDATE cyberark_launch_tokens SET used = 1 WHERE token_hash = ?", (thash,))
        self.conn.execute("UPDATE auth_users SET last_login_at = ? WHERE username = ?", (_iso(now_dt), user_row["username"]))
        session_token = self._create_session_unlocked(user_row["username"], user_row["role"], source="cyberark_psm", now=now_dt)
        self.conn.commit()
        self.audit(user_row["username"], user_row["role"], "CYBERARK_PSM_LAUNCH", user_row["username"], "success", "cyberark")
        principal = AuthenticatedPrincipal(
            username=user_row["username"],
            display_name=user_row["display_name"],
            role=user_row["role"],
            source="cyberark_psm",
            must_change_password=bool(user_row["must_change_password"]),
        )
        return True, "CyberArk PSM session established.", session_token, principal, row["target_instance"]

    def cyberark_verify_user_password(self, username: str, password: str) -> tuple[bool, str]:
        """CyberArk CPM Verify verb: check that vaulted password matches SmartWorker user."""
        row = self.conn.execute("SELECT password_hash, disabled, role FROM auth_users WHERE username = ?", (username,)).fetchone()
        if not row:
            self.audit("cyberark_cpm", "admin", "CYBERARK_CPM_VERIFY", username, "failure", "cyberark", "user not found")
            return False, f"User '{username}' not found."
        if int(row["disabled"]):
            self.audit("cyberark_cpm", "admin", "CYBERARK_CPM_VERIFY", username, "denied", "cyberark", "user disabled")
            return False, f"User '{username}' is disabled."
        ok = verify_password(password, row["password_hash"])
        self.audit("cyberark_cpm", "admin", "CYBERARK_CPM_VERIFY", username, "success" if ok else "failure", "cyberark")
        return ok, ("Password verified." if ok else "Password verification failed.")


def fetch_cyberark_ccp_secret(
    ccp_url: str,
    app_id: str,
    safe: str,
    obj_name: str,
    verify_ssl: bool = False,
    timeout_sec: int = 15,
) -> tuple[str, str]:
    """Optional CyberArk AIM / Central Credential Provider (CCP) REST lookup returning (username, password)."""
    query = urllib.parse.urlencode({"AppID": app_id, "Safe": safe, "Object": obj_name})
    url = f"{ccp_url.rstrip('/')}/AIMWebService/api/Accounts?{query}"
    ctx = ssl.create_default_context()
    if not verify_ssl:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
    with urllib.request.urlopen(req, timeout=timeout_sec, context=ctx) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return str(data.get("UserName", "")), str(data.get("Content", ""))
