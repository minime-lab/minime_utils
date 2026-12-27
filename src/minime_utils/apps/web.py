"""Shared FastAPI defaults for MiniMe services."""

import logging
import os
import tomllib
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from starlette.concurrency import run_in_threadpool

from ..minio.params import read_params
from .dotenv import load_dotenv
from .logger import MinimeLogger
from .paths import LocalPathResolver, MinioPath, MinioPathResolver
from .settings import load_settings
from .versioning import resolve_app_version


async def health() -> dict[str, str]:
    """Report process liveness."""
    return {"status": "ok"}


class MinimeApp(FastAPI):
    """Configure a MiniMe service from the project containing module_file."""

    def __init__(self, module_file: str | Path, **kwargs: Any) -> None:
        self._load_project(module_file)
        kwargs.setdefault("title", self.package_name)
        if "version" not in kwargs:
            kwargs["version"] = resolve_app_version(
                self.package_name,
                module_file=self.local_paths.root / "pyproject.toml",
                pyproject_parents=0,
            )
        super().__init__(**kwargs)

        self._configure_logging()
        self.minio_paths.paths.add(
            "params", MinioPath("minime-lab", f"apps/{self.package_name}/params.json")
        )
        self.dt_started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self.add_api_route("/health", health, methods=["GET"], tags=["Health"])

    def _load_project(self, module_file: str | Path) -> None:
        self.local_paths = LocalPathResolver.from_module(module_file)
        load_dotenv(module_file, required=True)
        self.env = os.getenv("ENV", "local")
        self.settings = load_settings(module_file)
        with (self.local_paths.root / "pyproject.toml").open("rb") as metadata:
            self.package_name = tomllib.load(metadata)["project"]["name"]

    def _configure_logging(self) -> None:
        logging.basicConfig(level=logging.INFO)
        config = self.settings["logging"]
        self.minio_paths = MinioPathResolver(
            bucket=config["minio_bucket"], root_prefix=config["minio_prefix"]
        )
        logs = self.minio_paths.add_relative_path("logs", "logs")
        self.minime_logger = MinimeLogger.from_config(
            self.settings,
            name=self.package_name,
            minio_bucket=logs.bucket,
            minio_prefix=logs.key,
            project_root=self.local_paths.root,
        )
        self.logger = self.minime_logger.logger

        self._original_lifespan = self.router.lifespan_context
        self.router.lifespan_context = self._lifespan
        self.middleware("http")(self._flush_logs_after_request)

    @asynccontextmanager
    async def _lifespan(self, app):
        try:
            path = self.minio_paths.paths.params
            self.params = await run_in_threadpool(
                read_params, bucket=path.bucket, key=path.key, create_if_missing=True
            )
            async with self._original_lifespan(app) as state:
                yield state
        finally:
            await run_in_threadpool(self.minime_logger.close)

    async def _flush_logs_after_request(self, request, call_next):
        try:
            return await call_next(request)
        finally:
            await run_in_threadpool(self.minime_logger.flush)
