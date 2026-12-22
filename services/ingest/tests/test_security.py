"""API-key generation, storage and config parsing."""
import pytest

from app.config import Settings, TenantKeyEntry, load_settings
from app.security import KEY_PREFIX, ApiKeyStore, generate_api_key, hash_api_key
from app.tenants import Tenant

ACME_KEY = "pm_live_acme-test-key-0123456789"
GLOBEX_KEY = "pm_live_globex-test-key-0123456789"


def entry(tenant_id="acme", key=ACME_KEY, rate=100.0, burst=200):
    return TenantKeyEntry(
        tenant=Tenant(id=tenant_id, rate_per_sec=rate, burst=burst), key=key
    )


# --- key generation -------------------------------------------------------

def test_generated_keys_have_prefix_and_entropy():
    keys = {generate_api_key() for _ in range(100)}
    assert len(keys) == 100  # no collisions in practice
    for key in keys:
        assert key.startswith(KEY_PREFIX)
        assert len(key) >= 40
        assert ":" not in key and "," not in key  # safe in config format


# --- key store ------------------------------------------------------------

def test_authenticate_returns_tenant_for_valid_key():
    store = ApiKeyStore((entry(), entry("globex", GLOBEX_KEY)))
    assert store.authenticate(ACME_KEY).id == "acme"
    assert store.authenticate(GLOBEX_KEY).id == "globex"


def test_authenticate_rejects_unknown_missing_and_blank_keys():
    store = ApiKeyStore((entry(),))
    assert store.authenticate("pm_live_not-a-real-key-000000") is None
    assert store.authenticate(None) is None
    assert store.authenticate("") is None


def test_store_keeps_only_hashes_never_plaintext():
    store = ApiKeyStore((entry(),))
    stored = list(store._by_hash)
    assert stored == [hash_api_key(ACME_KEY)]
    assert ACME_KEY not in repr(store.__dict__)


# --- config parsing -------------------------------------------------------

def test_unset_or_empty_env_disables_auth():
    assert load_settings({}).auth_enabled is False
    assert load_settings({"PULSEMESH_API_KEYS": "  "}).auth_enabled is False
    assert load_settings({}).entries == ()


def test_parses_multiple_tenants():
    settings = load_settings(
        {
            "PULSEMESH_API_KEYS": (
                f"acme:{ACME_KEY}:100:200, globex:{GLOBEX_KEY}:2.5:5"
            )
        }
    )
    assert settings.auth_enabled is True
    by_id = {e.tenant.id: e for e in settings.entries}
    assert by_id["acme"].tenant.rate_per_sec == 100.0
    assert by_id["acme"].tenant.burst == 200
    assert by_id["globex"].tenant.rate_per_sec == 2.5
    assert by_id["globex"].key == GLOBEX_KEY


@pytest.mark.parametrize(
    "raw",
    [
        "acme",  # not four fields
        f"acme:{ACME_KEY}:100",  # missing burst
        f"acme:{ACME_KEY}:fast:200",  # rate not a number
        f"acme:{ACME_KEY}:100:many",  # burst not an integer
        f"acme:{ACME_KEY}:0:200",  # rate must be > 0
        f"acme:{ACME_KEY}:-5:200",
        f"acme:{ACME_KEY}:100:0",  # burst must be >= 1
        "acme:short:100:200",  # key too weak
        f"bad tenant!:{ACME_KEY}:100:200",  # invalid tenant id
        f"acme:{ACME_KEY}:100:200,",  # stray comma -> empty entry
        f"acme:{ACME_KEY}:100:200,acme:{GLOBEX_KEY}:10:20",  # dup tenant
        f"acme:{ACME_KEY}:100:200,globex:{ACME_KEY}:10:20",  # dup key
    ],
)
def test_invalid_config_fails_loudly(raw):
    with pytest.raises(ValueError):
        load_settings({"PULSEMESH_API_KEYS": raw})


def test_config_errors_never_echo_the_secret():
    with pytest.raises(ValueError) as excinfo:
        load_settings({"PULSEMESH_API_KEYS": f"acme:{ACME_KEY}:fast:200"})
    assert ACME_KEY not in str(excinfo.value)


def test_settings_rejects_inconsistent_auth_flag():
    with pytest.raises(ValueError):
        Settings(entries=(), auth_enabled=True)
    with pytest.raises(ValueError):
        Settings(entries=(entry(),), auth_enabled=False)
