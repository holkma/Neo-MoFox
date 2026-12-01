"""BaseRouter CORS 配置测试。"""

from __future__ import annotations

from typing import ClassVar
from unittest.mock import MagicMock

from fastapi.middleware.cors import CORSMiddleware

from src.core.components.base.router import BaseRouter


class _WildcardRouter(BaseRouter):
    name = "wildcard"
    cors_origins: ClassVar[list[str]] = ["*"]

    def register_endpoints(self) -> None:
        """测试用路由无需端点。"""


class _WhitelistRouter(BaseRouter):
    name = "whitelist"
    cors_origins: ClassVar[list[str]] = ["https://example.com"]

    def register_endpoints(self) -> None:
        """测试用路由无需端点。"""


def _cors_middleware(router: BaseRouter):
    return [
        middleware
        for middleware in router.app.user_middleware
        if middleware.cls is CORSMiddleware
    ]


def test_wildcard_cors_disables_credentials() -> None:
    """通配源与 credentials 不能同时开启。"""
    router = _WildcardRouter(plugin=MagicMock())
    middlewares = _cors_middleware(router)
    assert len(middlewares) == 1
    assert middlewares[0].kwargs["allow_credentials"] is False


def test_whitelist_cors_keeps_credentials() -> None:
    """显式白名单仍允许 credentials。"""
    router = _WhitelistRouter(plugin=MagicMock())
    middlewares = _cors_middleware(router)
    assert len(middlewares) == 1
    assert middlewares[0].kwargs["allow_credentials"] is True
