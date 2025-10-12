from __future__ import annotations
from dataclasses import dataclass
from typing import Dict, List, Optional
from fastapi import Depends, HTTPException, Security
from fastapi.security import APIKeyHeader
from .config import settings

API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=False)

@dataclass
class TenantContext:
    tenant_id: str
    scopes: Optional[List[str]] = None

def _key_map() -> Dict[str, str]:
    return settings.API_KEYS or {}

async def get_current_tenant(api_key: Optional[str] = Security(API_KEY_HEADER)) -> TenantContext:
    if not api_key:
        raise HTTPException(status_code=401, detail="Missing API key")
    for tenant, key in _key_map().items():
        if api_key == key:
            scopes = ["default"]
            if tenant == "admin":
                scopes.append("admin")
            return TenantContext(tenant_id=tenant, scopes=scopes)
    raise HTTPException(status_code=403, detail="Invalid API key")

__all__ = ["TenantContext", "get_current_tenant"]
